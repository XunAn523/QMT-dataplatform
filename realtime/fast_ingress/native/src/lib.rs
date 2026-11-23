//! Fixed-capacity, allocation-free-after-startup SPSC ingress primitives.
//!
//! `try_publish` never waits, sleeps, allocates, writes files, or performs network I/O.
//! A full ring returns the original value to its caller so the upper layer can emit an
//! explicit GAP without blocking the callback thread.

use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use core::ptr;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// One of the four independent raw-fact ingress lanes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Lane {
    L1Tick = 0,
    L2Quote = 1,
    L2Order = 2,
    L2Transaction = 3,
}

/// A fixed-size descriptor. Payload ownership remains in a future preallocated page pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub struct FrameDescriptor {
    pub lane: Lane,
    pub generation: u64,
    pub callback_seq: u64,
    pub lane_seq: u64,
    pub record_index: u32,
    pub payload_page: u32,
    pub payload_len: u32,
    pub t0_mono_ns: u64,
}

/// C-compatible metrics used by the production Python binding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub struct FfiRingMetrics {
    pub capacity: usize,
    pub depth: usize,
    pub high_watermark: usize,
    pub overflow_total: usize,
}

/// Construction error for a bounded payload page pool.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PagePoolError {
    ZeroPageCount,
    ZeroPageSize,
    TooManyPages,
}

/// A lease to one preallocated payload page. Dropping it returns the page to the pool.
#[must_use = "a page lease must be transferred to a bounded consumer or dropped"]
pub struct PageLease<'pool> {
    pool: &'pool PagePool,
    index: u32,
}

impl PageLease<'_> {
    #[must_use]
    pub const fn index(&self) -> u32 {
        self.index
    }

    #[must_use]
    pub fn bytes_mut(&mut self) -> &mut [u8] {
        // SAFETY: a lease is issued only after atomically reserving this unique page bit.
        unsafe { (&mut *self.pool.pages[self.index as usize].get()).as_mut() }
    }
}

impl Drop for PageLease<'_> {
    fn drop(&mut self) {
        self.pool
            .available_pages
            .fetch_or(1_u64 << self.index, Ordering::Release);
    }
}

/// Preallocated fixed-size payload pages. Allocation occurs only in [`PagePool::new`].
pub struct PagePool {
    pages: Box<[UnsafeCell<Box<[u8]>>]>,
    available_pages: AtomicU64,
}

unsafe impl Sync for PagePool {}

impl PagePool {
    /// Allocate all pages once.
    ///
    /// # Errors
    ///
    /// Returns [`PagePoolError`] when the requested count or page size is invalid.
    pub fn new(page_count: usize, page_size: usize) -> Result<Self, PagePoolError> {
        if page_count == 0 {
            return Err(PagePoolError::ZeroPageCount);
        }
        if page_size == 0 {
            return Err(PagePoolError::ZeroPageSize);
        }
        if page_count > u64::BITS as usize {
            return Err(PagePoolError::TooManyPages);
        }
        let pages = (0..page_count)
            .map(|_| UnsafeCell::new(vec![0_u8; page_size].into_boxed_slice()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let available_pages = if page_count == u64::BITS as usize {
            u64::MAX
        } else {
            (1_u64 << page_count) - 1
        };
        Ok(Self {
            pages,
            available_pages: AtomicU64::new(available_pages),
        })
    }

    #[must_use]
    pub fn try_acquire(&self) -> Option<PageLease<'_>> {
        let mut available = self.available_pages.load(Ordering::Acquire);
        loop {
            if available == 0 {
                return None;
            }
            let page_bit = available.trailing_zeros();
            let updated = available & !(1_u64 << page_bit);
            match self.available_pages.compare_exchange_weak(
                available,
                updated,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(PageLease {
                        pool: self,
                        index: page_bit,
                    });
                }
                Err(observed) => available = observed,
            }
        }
    }

    #[must_use]
    pub fn page_count(&self) -> usize {
        self.pages.len()
    }

    #[must_use]
    pub fn available_count(&self) -> usize {
        self.available_pages.load(Ordering::Acquire).count_ones() as usize
    }
}

/// The rejected value and the full-ring capacity.
#[derive(Debug, Eq, PartialEq)]
pub struct RingFull<T> {
    pub value: T,
    pub capacity: usize,
}

/// Construction error for a ring that cannot use masking-based indexing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RingCapacityError {
    Zero,
    NotPowerOfTwo,
}

/// Observable, bounded metrics updated without waiting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RingMetrics {
    pub capacity: usize,
    pub depth: usize,
    pub high_watermark: usize,
    pub overflow_total: usize,
}

/// A single-producer/single-consumer bounded ring.
///
/// Callers must designate exactly one producer thread and exactly one consumer thread.
/// The ring is `Sync` only to permit those two threads to share it; using multiple
/// producers or multiple consumers is outside this type's contract.
pub struct SpscRing<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    mask: usize,
    head: AtomicUsize,
    tail: AtomicUsize,
    high_watermark: AtomicUsize,
    overflow_total: AtomicUsize,
}

unsafe impl<T: Send> Sync for SpscRing<T> {}
unsafe impl<T: Send> Send for SpscRing<T> {}

impl<T> SpscRing<T> {
    /// Allocate all slot storage once. `capacity` must be a nonzero power of two.
    ///
    /// # Errors
    ///
    /// Returns [`RingCapacityError`] when `capacity` is zero or not a power of two.
    pub fn new(capacity: usize) -> Result<Self, RingCapacityError> {
        if capacity == 0 {
            return Err(RingCapacityError::Zero);
        }
        if !capacity.is_power_of_two() {
            return Err(RingCapacityError::NotPowerOfTwo);
        }
        let slots = (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(Self {
            slots,
            mask: capacity - 1,
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
            high_watermark: AtomicUsize::new(0),
            overflow_total: AtomicUsize::new(0),
        })
    }

    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.mask + 1
    }

    /// Publish once. This method is the callback-facing nonblocking boundary.
    ///
    /// # Errors
    ///
    /// Returns [`RingFull`] with the original value when the fixed capacity is exhausted.
    pub fn try_publish(&self, value: T) -> Result<(), RingFull<T>> {
        let head = self.head.load(Ordering::Relaxed);
        let tail = self.tail.load(Ordering::Acquire);
        let depth = head.wrapping_sub(tail);
        if depth >= self.capacity() {
            self.overflow_total.fetch_add(1, Ordering::Relaxed);
            return Err(RingFull {
                value,
                capacity: self.capacity(),
            });
        }
        let index = head & self.mask;
        // SAFETY: SPSC ownership gives the producer exclusive access to this empty slot.
        unsafe { (*self.slots[index].get()).write(value) };
        let new_depth = depth + 1;
        self.update_high_watermark(new_depth);
        self.head.store(head.wrapping_add(1), Ordering::Release);
        Ok(())
    }

    /// Consume one value, or return immediately when empty.
    #[must_use]
    pub fn try_consume(&self) -> Option<T> {
        let tail = self.tail.load(Ordering::Relaxed);
        let head = self.head.load(Ordering::Acquire);
        if head == tail {
            return None;
        }
        let index = tail & self.mask;
        // SAFETY: acquire observes the producer's initialized slot; the sole consumer owns it.
        let value = unsafe { ptr::read((*self.slots[index].get()).as_ptr()) };
        self.tail.store(tail.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    #[must_use]
    pub fn metrics(&self) -> RingMetrics {
        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);
        RingMetrics {
            capacity: self.capacity(),
            depth: head.wrapping_sub(tail).min(self.capacity()),
            high_watermark: self.high_watermark.load(Ordering::Relaxed),
            overflow_total: self.overflow_total.load(Ordering::Relaxed),
        }
    }

    fn update_high_watermark(&self, candidate: usize) {
        let mut observed = self.high_watermark.load(Ordering::Relaxed);
        while candidate > observed {
            match self.high_watermark.compare_exchange_weak(
                observed,
                candidate,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(current) => observed = current,
            }
        }
    }
}

impl<T> Drop for SpscRing<T> {
    fn drop(&mut self) {
        while self.try_consume().is_some() {}
    }
}

/// Allocate an opaque production descriptor ring.
#[no_mangle]
pub extern "C" fn data_platform_ingress_ring_new(
    capacity: usize,
) -> *mut SpscRing<FrameDescriptor> {
    SpscRing::new(capacity).map_or(ptr::null_mut(), |ring| Box::into_raw(Box::new(ring)))
}

/// Release an opaque production descriptor ring.
///
/// # Safety
/// `ring` must be null or a pointer returned by `data_platform_ingress_ring_new`
/// which has not previously been freed.
#[no_mangle]
pub unsafe extern "C" fn data_platform_ingress_ring_free(ring: *mut SpscRing<FrameDescriptor>) {
    if !ring.is_null() {
        // SAFETY: required by this function's public pointer ownership contract.
        unsafe { drop(Box::from_raw(ring)) };
    }
}

/// Report whether the sole producer can publish without overwriting a Python slot.
///
/// # Safety
/// `ring` must be a live pointer returned by `data_platform_ingress_ring_new`.
#[no_mangle]
pub unsafe extern "C" fn data_platform_ingress_ring_can_publish(
    ring: *const SpscRing<FrameDescriptor>,
) -> bool {
    // SAFETY: required by this function's public pointer lifetime contract.
    unsafe { ring.as_ref() }.is_some_and(|value| value.metrics().depth < value.capacity())
}

/// Make one nonblocking descriptor publish attempt. Returns 1, 0, or -1.
///
/// # Safety
/// `ring` must be a live pointer returned by `data_platform_ingress_ring_new`.
#[no_mangle]
pub unsafe extern "C" fn data_platform_ingress_ring_try_publish(
    ring: *const SpscRing<FrameDescriptor>,
    descriptor: FrameDescriptor,
) -> i32 {
    // SAFETY: required by this function's public pointer lifetime contract.
    let Some(ring) = (unsafe { ring.as_ref() }) else {
        return -1;
    };
    i32::from(ring.try_publish(descriptor).is_ok())
}

/// Consume one descriptor immediately. Returns 1, 0, or -1.
///
/// # Safety
/// Both pointers must remain valid for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn data_platform_ingress_ring_try_consume(
    ring: *const SpscRing<FrameDescriptor>,
    output: *mut FrameDescriptor,
) -> i32 {
    // SAFETY: required by this function's public pointer lifetime contract.
    let (Some(ring), Some(output)) = (unsafe { ring.as_ref() }, unsafe { output.as_mut() }) else {
        return -1;
    };
    ring.try_consume().map_or(0, |value| {
        *output = value;
        1
    })
}

/// Copy current bounded ring metrics into a caller-owned structure.
///
/// # Safety
/// Both pointers must remain valid for the duration of this call.
#[no_mangle]
pub unsafe extern "C" fn data_platform_ingress_ring_metrics(
    ring: *const SpscRing<FrameDescriptor>,
    output: *mut FfiRingMetrics,
) -> bool {
    // SAFETY: required by this function's public pointer lifetime contract.
    let (Some(ring), Some(output)) = (unsafe { ring.as_ref() }, unsafe { output.as_mut() }) else {
        return false;
    };
    let metrics = ring.metrics();
    *output = FfiRingMetrics {
        capacity: metrics.capacity,
        depth: metrics.depth,
        high_watermark: metrics.high_watermark,
        overflow_total: metrics.overflow_total,
    };
    true
}

/// Linux-only raw monotonic clock and nonblocking `eventfd` signal primitives.
#[cfg(target_os = "linux")]
pub mod linux {
    use core::ffi::{c_int, c_uint, c_void};
    use std::io;
    use std::os::fd::RawFd;

    const CLOCK_MONOTONIC_RAW: c_int = 4;
    const EFD_NONBLOCK: c_int = 0x800;
    const EFD_CLOEXEC: c_int = 0x80_000;

    #[repr(C)]
    struct Timespec {
        tv_sec: i64,
        tv_nsec: i64,
    }

    extern "C" {
        fn clock_gettime(clock_id: c_int, time: *mut Timespec) -> c_int;
        fn close(fd: c_int) -> c_int;
        fn eventfd(initial_value: c_uint, flags: c_int) -> c_int;
        fn write(fd: c_int, buffer: *const c_void, count: usize) -> isize;
    }

    /// Read `CLOCK_MONOTONIC_RAW` without wall-clock adjustments.
    ///
    /// # Errors
    ///
    /// Returns the operating-system error when the clock cannot be read.
    pub fn monotonic_raw_ns() -> io::Result<u64> {
        let mut value = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `value` is a valid mutable timespec pointer for the C ABI call.
        if unsafe { clock_gettime(CLOCK_MONOTONIC_RAW, core::ptr::addr_of_mut!(value)) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((value.tv_sec as u64) * 1_000_000_000 + value.tv_nsec as u64)
    }

    /// A nonblocking event counter used to wake a consumer after a successful publish.
    pub struct EventFd {
        fd: RawFd,
    }

    impl EventFd {
        /// Create a close-on-exec, nonblocking event counter.
        ///
        /// # Errors
        ///
        /// Returns the operating-system error if `eventfd` creation fails.
        pub fn new() -> io::Result<Self> {
            // SAFETY: constant flags and zero initial value follow the eventfd C ABI.
            let fd = unsafe { eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self { fd })
        }

        /// Signal once without waiting.
        ///
        /// # Errors
        ///
        /// Returns `WouldBlock` when the counter is saturated; callers must not retry inline.
        pub fn try_signal(&self) -> io::Result<()> {
            let increment = 1_u64.to_ne_bytes();
            // SAFETY: the buffer is valid for exactly eight bytes, as required by eventfd.
            let written = unsafe { write(self.fd, increment.as_ptr().cast(), increment.len()) };
            if written == increment.len() as isize {
                return Ok(());
            }
            Err(io::Error::last_os_error())
        }
    }

    impl Drop for EventFd {
        fn drop(&mut self) {
            // SAFETY: `fd` was created by eventfd and is owned by this object.
            let _ = unsafe { close(self.fd) };
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;

    use super::{PagePool, PagePoolError, RingCapacityError, SpscRing};

    #[test]
    fn page_pool_is_fixed_capacity_and_recycles_pages() {
        let pool = PagePool::new(2, 16).expect("valid page pool");
        let mut first = pool.try_acquire().expect("first page");
        first.bytes_mut()[0] = 7;
        let second = pool.try_acquire().expect("second page");
        assert_eq!(pool.available_count(), 0);
        assert!(pool.try_acquire().is_none());
        drop(second);
        assert_eq!(pool.available_count(), 1);
        let recycled = pool.try_acquire().expect("recycled page");
        assert_eq!(recycled.index(), 1);
        drop(recycled);
        drop(first);
        assert_eq!(pool.available_count(), 2);
        assert_eq!(pool.page_count(), 2);
    }

    #[test]
    fn page_pool_rejects_invalid_construction() {
        assert!(matches!(
            PagePool::new(0, 1),
            Err(PagePoolError::ZeroPageCount)
        ));
        assert!(matches!(
            PagePool::new(1, 0),
            Err(PagePoolError::ZeroPageSize)
        ));
        assert!(matches!(
            PagePool::new(65, 1),
            Err(PagePoolError::TooManyPages)
        ));
    }

    #[test]
    fn rejects_invalid_capacity() {
        assert!(matches!(
            SpscRing::<u64>::new(0),
            Err(RingCapacityError::Zero)
        ));
        assert!(matches!(
            SpscRing::<u64>::new(3),
            Err(RingCapacityError::NotPowerOfTwo)
        ));
    }

    #[test]
    fn preserves_fifo_and_returns_full_immediately() {
        let ring = SpscRing::new(2).expect("valid capacity");
        assert!(ring.try_publish(10).is_ok());
        assert!(ring.try_publish(20).is_ok());
        let full = ring.try_publish(30).expect_err("ring must be full");
        assert_eq!(full.value, 30);
        assert_eq!(full.capacity, 2);
        assert_eq!(ring.try_consume(), Some(10));
        assert_eq!(ring.try_consume(), Some(20));
        assert_eq!(ring.try_consume(), None);
        assert_eq!(ring.metrics().overflow_total, 1);
    }

    #[test]
    fn concurrent_spsc_sequence_is_monotonic() {
        const COUNT: u64 = 1_000_000;
        let ring = Arc::new(SpscRing::new(1024).expect("valid capacity"));
        let producer_ring = Arc::clone(&ring);
        let producer = thread::spawn(move || {
            for sequence in 0..COUNT {
                let mut value = sequence;
                loop {
                    match producer_ring.try_publish(value) {
                        Ok(()) => break,
                        Err(full) => {
                            value = full.value;
                            core::hint::spin_loop();
                        }
                    }
                }
            }
        });
        let consumer_ring = Arc::clone(&ring);
        let consumer = thread::spawn(move || {
            let mut expected = 0;
            while expected < COUNT {
                if let Some(value) = consumer_ring.try_consume() {
                    assert_eq!(value, expected);
                    expected += 1;
                } else {
                    core::hint::spin_loop();
                }
            }
        });
        producer.join().expect("producer thread");
        consumer.join().expect("consumer thread");
    }
}
