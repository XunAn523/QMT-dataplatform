"""Separate successful execution, source review and resumable interruption."""
import errno


def capture_exit_code(result, total, expects_ack):
    if result.get('status') == 'DAILY_CAPTURE_STOPPED':
        return 130
    counts = result.get('counts', {})
    delivered = counts.get('delivered', counts.get('DELIVERED_NOT_PUBLISHED', 0))
    complete = (result.get('status') == 'DAILY_CAPTURE_FINISHED_NOT_PUBLICATION_CONFIRMATION'
                and delivered == total
                and not any(counts.get(key, 0) for key in
                            ('CAPTURE_REQUIRES_REVIEW', 'UPLOAD_REQUIRES_REVIEW', 'TRADING_DAY_UNCONFIRMED')))
    if expects_ack:
        complete = complete and result.get('ack_pending') == 0 and sum(
            (result.get('ack_counts') or {}).get(key, 0)
            for key in ('ACK_VERIFIED', 'ACK_REQUIRES_REVIEW')) == total
    return 0 if complete else 2


def run_outcome(summary):
    if summary['missing']:
        return 'INCOMPLETE'
    reference = summary.get('reference_status')
    observed = summary.get('reference_observed')
    return ('COMPLETED_WITH_REVIEW' if summary['review'] or
            (reference is not None and reference != 'REFERENCE_RUN_FINISHED') or
            (observed is not None and observed != 'REFERENCE_RUN_FINISHED') else
            'COMPLETED_WITH_SUSPENSIONS' if summary.get('suspended') else 'VERIFIED')


def transient_transport(exc):
    # Do not retry filesystem permissions, missing paths, authentication or
    # source/identity errors. No database operation uses this predicate.
    errors = getattr(exc, 'errors', None)
    if type(exc).__name__ == 'NoValidConnectionsError' and isinstance(errors, dict) and errors:
        return all(transient_transport(value) for value in errors.values())
    if type(exc).__name__ == 'SSHException':
        return (str(exc) in ('Server connection dropped', 'SSH session not active',
                             'No existing session', 'Socket is closed', 'Channel closed.')
                or str(exc).startswith('Error reading SSH protocol banner'))
    return isinstance(exc, (TimeoutError, ConnectionError, EOFError)) or (
        isinstance(exc, OSError) and exc.errno in
        (errno.ECONNRESET, errno.ECONNABORTED, errno.ETIMEDOUT, errno.EPIPE,
         errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH))
