#pragma once
#include <stdint.h>
#ifdef _WIN32
#define QMT_STORAGE_API __declspec(dllexport)
#else
#define QMT_STORAGE_API __attribute__((visibility("default")))
#endif
#ifdef __cplusplus
extern "C" {
#endif
// Fixed-width C ABI. The descriptor is copied during startup. Runtime buffers
// are copied by try_append before return; try_read destinations remain borrowed
// until their completion or a joined close. One endpoint owner/poller thread.
typedef struct qmt_storage_options_v1 {
    uint64_t version, bytes, epoch, stream, max_payload, segment_bytes;
    uint64_t pool_bytes, queue_bytes, queue_items, control_reserve;
    uint64_t max_records, max_log_bytes, group_window_us, recovery_only;
} qmt_storage_options_v1;
typedef struct qmt_storage_completion_v1 {
    uint64_t version, id_hi, id_lo, epoch, stream, sequence;
    uint64_t segment, offset, size, outcome, error;
    unsigned char payload_sha256[32], record_sha256[32];
} qmt_storage_completion_v1;
QMT_STORAGE_API uint64_t qmt_storage_abi_version(void);
QMT_STORAGE_API const char* qmt_storage_build(void);
QMT_STORAGE_API const char* qmt_storage_last_error(void);
QMT_STORAGE_API void* qmt_storage_open(const char* utf8_root, const qmt_storage_options_v1* options);
// Admission: 0 accepted, 1 backpressure, 2 rejected, -1 API misuse/exception.
QMT_STORAGE_API int qmt_storage_try_append(void*, uint64_t hi, uint64_t lo, const void*, uint64_t bytes, int control);
QMT_STORAGE_API int qmt_storage_try_read(void*, uint64_t hi, uint64_t lo, void*, uint64_t bytes);
// Poll: 1 completion, 0 empty, -1 API misuse/exception. Inspect is offline only.
QMT_STORAGE_API int qmt_storage_try_poll(void*, qmt_storage_completion_v1*);
QMT_STORAGE_API int qmt_storage_inspect(void*, uint64_t hi, uint64_t lo, qmt_storage_completion_v1*);
QMT_STORAGE_API int qmt_storage_failed(void*);
QMT_STORAGE_API int qmt_storage_close(void*); // management only: joins I/O, does not destroy handle
QMT_STORAGE_API void qmt_storage_destroy(void*); // after callers stopped; may join as a last resort
#ifdef __cplusplus
}
#endif
