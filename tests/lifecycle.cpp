#include <rstd/test/gtest.hpp>
import liserveto;
using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liserveto;

auto broadcast_shutdown() -> rstd::async::coro<bool> {
    auto shutdown  = Shutdown::make().unwrap();
    auto abandoned = shutdown.notified();
    EXPECT_TRUE(
        (co_await rstd::async::timeout(rstd::move(abandoned), rstd::time::Duration {})).is_err());
    auto first  = rstd::async::spawn(shutdown.notified());
    auto second = rstd::async::spawn(shutdown.notified());
    co_await rstd::async::yield_now();
    shutdown.request_stop().unwrap();
    auto a    = co_await rstd::move(first);
    auto b    = co_await rstd::move(second);
    auto late = co_await shutdown.notified();
    co_return a.is_ok() && a->is_ok() && b.is_ok() && b->is_ok() && late.is_ok();
}
TEST(Lifecycle, ShutdownBroadcastsAndLateWaitersObservePersistentStop) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto result  = runtime.block_on(rstd::async::timeout(
        rstd::async::into_future(broadcast_shutdown()), rstd::time::Duration::from_secs(u64(1))));
    ASSERT_TRUE(result.is_ok());
    EXPECT_TRUE(*result);
}

struct RetainedWork {
    rstd::sync::atomic::Atomic<bool> entered { false }, release { false }, finished { false };
    rstd::sync::atomic::Atomic<bool> dropped { false }, premature { false };
    rstd::sync::Mutex<Option<RequestLifetime>> lifetime;
};
struct RetainedResource {
    rstd::sync::Arc<RetainedWork> work;
    explicit RetainedResource(rstd::sync::Arc<RetainedWork> state): work(rstd::move(state)) {}
    ~RetainedResource() {
        work->premature.store(! work->finished.load());
        work->dropped.store(true);
    }
};
struct RetainedIO {
    rstd::bytes::Bytes input;
    auto poll_read(mut_ref<RetainedIO> self, rstd::task::Context&, rstd::bytes::BytesMut& output)
        -> rstd::task::Poll<rstd::io::Result<usize>> {
        auto input = rstd::exchange(self->input, rstd::bytes::Bytes {});
        output.put_slice(input.as_slice());
        return rstd::task::Poll<rstd::io::Result<usize>>::Ready(Ok(input.len()));
    }
    auto poll_write(mut_ref<RetainedIO>, rstd::task::Context&, const rstd::bytes::Bytes& input)
        -> rstd::task::Poll<rstd::io::Result<usize>> {
        return rstd::task::Poll<rstd::io::Result<usize>>::Ready(Ok(input.len()));
    }
    auto poll_flush(mut_ref<RetainedIO>, rstd::task::Context&)
        -> rstd::task::Poll<rstd::io::Result<empty>> {
        return rstd::task::Poll<rstd::io::Result<empty>>::Ready(Ok(empty {}));
    }
    auto poll_shutdown(mut_ref<RetainedIO>, rstd::task::Context&)
        -> rstd::task::Poll<rstd::io::Result<empty>> {
        return rstd::task::Poll<rstd::io::Result<empty>>::Ready(Ok(empty {}));
    }
};

auto retain_cancelled_work() -> rstd::async::coro<bool> {
    auto work     = rstd::sync::Arc<RetainedWork>::make();
    auto endpoint = Endpoint::make([work = work.clone()](
                                       Request request) -> rstd::async::coro<ResponseResult> {
        work->lifetime.lock().unwrap()->insert(request.lifetime.clone());
        request.cleanup().unwrap().retain(rstd::sync::Arc<RetainedResource>::make(work.clone()));
        auto result = co_await request.run_blocking([work = work.clone()] {
            work->entered.store(true);
            while (! work->release.load()) rstd::hint::spin_loop();
            work->finished.store(true);
        });
        co_return result.is_ok() ? ResponseResult(Ok(Response {}))
                                 : ResponseResult(Err(Error { ErrorKind::Internal }));
    });
    auto task     = ConnectionTask::spawn(RetainedIO { rstd::bytes::Bytes::copy_from_slice(
                                              "GET / HTTP/1.1\r\nHost: x\r\n\r\n"_bytes) },
                                          rstd::sync::Arc<Endpoint>::make(rstd::move(endpoint)),
                                          Shutdown::make().unwrap());
    while (! work->entered.load()) co_await rstd::async::yield_now();
    task.abort();
    auto premature = co_await rstd::async::timeout(rstd::future::by_ref(task),
                                                   rstd::time::Duration::from_millis(u64(1)));
    auto held      = ! work->dropped.load() &&
                     work->lifetime.lock().unwrap()->as_ref().unwrap().report().is_none();
    work->release.store(true);
    if (premature.is_ok()) co_return false;
    auto             joined = co_await rstd::future::by_ref(task);
    auto             report = work->lifetime.lock().unwrap()->as_ref().unwrap().report();
    co_return held&& joined.is_err() && joined.unwrap_err().is_aborted() && work->dropped.load() &&
        ! work->premature.load() && report.is_some() &&
        report->outcome == ResponseOutcome::Cancelled;
}
TEST(Lifecycle, RetainedOwnerSurvivesCancelledBlockingWorkUntilCleanupDrains) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(retain_cancelled_work()));
}
