#ifndef UV_EMBEDDER_H_
#define UV_EMBEDDER_H_

#include "uv.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Runs under the signal lock: async-signal-safe, nonblocking work only;
 * never re-enter libuv. Return nonzero to annotate the queued signal. */
typedef int (*uv_signal_ingress_cb)(void* opaque, int signum);
/* Replaces signal_cb; targeted is ORed when pending deliveries coalesce. */
typedef void (*uv_signal_delivery_cb)(uv_signal_t* handle,
                                      int signum,
                                      int targeted);

typedef struct {
  uv_signal_t handle;
  uv_signal_ingress_cb ingress_cb;
  uv_signal_delivery_cb delivery_cb;
  void* opaque;
} uv_signal_ingress_t;

/* Callback/opaque are fixed at init; referenced storage lives until close callback. */
UV_EXTERN int uv_signal_ingress_init(uv_loop_t* loop,
                                    uv_signal_ingress_t* handle,
                                    uv_signal_ingress_cb ingress_cb,
                                    uv_signal_delivery_cb delivery_cb,
                                    void* opaque);

typedef struct {
  uv_rusage_t usage;
  int available;
} uv_process_rusage_t;

/* Register after uv_spawn(), before running the loop. Storage must remain live
 * through the process close callback; available is set before the exit callback.
 * Unsupported platforms return UV_ENOSYS without modifying storage. */
UV_EXTERN int uv_process_capture_rusage(uv_process_t* process,
                                       uv_process_rusage_t* rusage);

#ifndef _WIN32
UV_EXTERN int uv_process_get_exit_status(const uv_process_t* process,
                                         int64_t* exit_status,
                                         int* term_signal);

typedef struct uv_process_adopt_s uv_process_adopt_t;
typedef void (*uv_process_adopt_cb)(uv_process_adopt_t* process,
                                    int64_t exit_status,
                                    int term_signal,
                                    int wait_error);

struct uv_process_adopt_s {
  uv_process_t handle;
  uv_process_adopt_cb exit_cb;
  int wait_error;
  uv_pid_t owner_pid;
};

/* Loop-thread ownership transfer of a child PID; failure leaves storage
 * untouched. Completion is deferred. Closing returns reap ownership. */
UV_EXTERN int uv_process_adopt(uv_loop_t* loop,
                               uv_process_adopt_t* process,
                               uv_pid_t pid,
                               uv_process_adopt_cb exit_cb);
/* Returns one for a cached/new exit, zero while live, or a negative wait error.
 * Terminal results detach the wait owner and suppress deferred callbacks. */
UV_EXTERN int uv_process_adopt_wait(uv_process_adopt_t* process,
                                    int blocking,
                                    int64_t* exit_status,
                                    int* term_signal);
#endif

enum uv_fs_event_detail {
  UV_FS_EVENT_DETAIL_CREATE = 0x0100,
  UV_FS_EVENT_DETAIL_REMOVE = 0x0200,
  UV_FS_EVENT_DETAIL_MOVE_FROM = 0x0400,
  UV_FS_EVENT_DETAIL_MOVE_TO = 0x0800,
  UV_FS_EVENT_DETAIL_MOVE_SELF = 0x1000,
  UV_FS_EVENT_DETAIL_MODIFY = 0x2000,
  UV_FS_EVENT_DETAIL_DIRECTORY = 0x4000,
  UV_FS_EVENT_DETAIL_SELF = 0x8000,
  UV_FS_EVENT_DETAIL_OVERFLOW = 0x10000,
  UV_FS_EVENT_DETAIL_MASK = 0x1ff00
};

UV_EXTERN int uv_fs_event_start_detailed(uv_fs_event_t* handle,
                                         uv_fs_event_cb cb,
                                         const char* path,
                                         unsigned int flags);

#ifndef _WIN32
UV_EXTERN int uv_fs_open_threadpool(uv_loop_t* loop,
                                     uv_fs_t* req,
                                     const char* path,
                                     int flags,
                                     int mode,
                                     uv_fs_cb cb);
#endif

/* Loop-thread APIs for a submitted asynchronous open before callback delivery.
 * Interrupt retries up to a one-second deadline; zero confirms worker completion,
 * not cancellation or callback delivery. Unsupported backends return UV_ENOSYS. */
UV_EXTERN int uv_fs_interrupt_open(uv_fs_t* req);
/* Returns one while thread-pool work is queued/running, zero when finished or
 * cancelled, or a negative error for invalid requests/unsupported backends. */
UV_EXTERN int uv_fs_open_is_pending(const uv_fs_t* req);

#ifdef _WIN32
UV_EXTERN int uv_getrusage_process(uv_os_fd_t process, uv_rusage_t* rusage);

/* Set a Windows TTY mode with terminal-generated signals optionally enabled. */
UV_EXTERN int uv_tty_set_mode_with_cbreak(uv_tty_t* tty,
                                          uv_tty_mode_t mode,
                                          int cbreak);
#endif

#ifdef __cplusplus
}
#endif

#endif /* UV_EMBEDDER_H_ */
