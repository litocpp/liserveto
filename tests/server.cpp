#include <rstd/test/gtest.hpp>
import liserveto;
using namespace rstd::prelude;
using namespace rstd::literals;
using namespace lihttpto;
using namespace liserveto;
using lihttpto::Response;

auto endpoint_loopback() -> rstd::async::coro<bool> {
    auto listener =
        rstd::net::TcpListener::bind(rstd::net::SocketAddr::ipv4_loopback(u16())).unwrap();
    auto address  = listener.local_addr().unwrap();
    auto stop     = liserveto::Shutdown::make().unwrap();
    int  calls    = 0;
    auto endpoint = liserveto::Endpoint::make(
        [&](liserveto::Request request) -> rstd::async::coro<liserveto::ResponseResult> {
            if (request.peer.is_none())
                co_return Err(liserveto::Error { liserveto::ErrorKind::Internal });
            ++calls;
            if (calls == 1) {
                if (request.target() != "/one"_str)
                    co_return Err(liserveto::Error { liserveto::ErrorKind::Internal });
                co_return Ok(liserveto::Response::stream(liserveto::Body::from_bytes(
                    rstd::bytes::Bytes::copy_from_slice("ok"_str.as_bytes()))));
            }
            if (request.target() != "/two"_str)
                co_return Err(liserveto::Error { liserveto::ErrorKind::Internal });
            co_return Ok(liserveto::Response::bytes(
                rstd::bytes::Bytes::copy_from_slice("next"_str.as_bytes())));
        });
    auto server = rstd::async::AbortOnDropHandle(rstd::async::spawn(
        liserveto::serve(rstd::move(listener),
                         rstd::sync::Arc<liserveto::Endpoint>::make(rstd::move(endpoint)),
                         stop.clone())));
    auto client = (co_await rstd::net::TcpStream::connect(address)).unwrap();
    auto sent   = co_await rstd::async::io::write_all(
        client,
        rstd::bytes::Bytes::copy_from_slice(
            "GET /one HTTP/1.1\r\nHost: x\r\n\r\nGET /two HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"_str
                .as_bytes()));
    if (sent.is_err()) co_return false;
    rstd::bytes::BytesMut output;
    for (;;) {
        rstd::bytes::BytesMut chunk;
        auto                  read = co_await rstd::async::io::read(client, chunk);
        if (read.is_err()) co_return false;
        if (*read == usize()) break;
        output.put_slice(chunk.as_slice());
        if (output.len() > usize(4096)) co_return false;
    }
    (void)stop.request_stop();
    auto report = co_await rstd::move(server);
    if (report.is_err() || report->is_err() || (**report).accepted != usize(1) ||
        (**report).failed != usize() || calls != 2)
        co_return false;
    auto text = rstd::str_::from_utf8(output.as_slice()).unwrap();
    co_return text.contains(
        "Transfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n2\r\nok\r\n0\r\n\r\nHTTP/1.1 200"_str) &&
        text.ends_with("Connection: close\r\n\r\nnext"_str);
}
TEST(EndpointServer, LoopbackReusesConnectionAndPassesPeerThroughServe) {
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto result  = runtime.block_on(rstd::async::timeout(
        rstd::async::into_future(endpoint_loopback()), rstd::time::Duration::from_secs(u64(2))));
    ASSERT_TRUE(result.is_ok());
    EXPECT_TRUE(*result);
}

namespace
{
struct Echo {
    auto operator()(Connection& connection, const RequestHead&, const Shutdown&) const
        -> rstd::async::coro<Result<empty, ConnectionError>> {
        lihttpto::Response response;
        response.body = rstd::bytes::Bytes::copy_from_slice("ok"_str.as_bytes());
        co_return co_await connection.respond(response, true);
    }
};
struct UpgradeEcho {
    bool wait_for_close;
    auto operator()(Connection& connection, const RequestHead&, const Shutdown&) const
        -> rstd::async::coro<Result<empty, ConnectionError>> {
        auto prepared = connection.prepare_upgrade(UpgradeProtocol::make("sample"_str).unwrap());
        if (prepared.is_err()) co_return Err(ConnectionError { ConnectionErrorKind::State });
        auto upgraded = co_await connection.upgrade(rstd::move(prepared).unwrap());
        if (upgraded.is_err()) co_return Err(rstd::move(upgraded).unwrap_err());
        auto written = co_await rstd::async::io::write_all(upgraded->stream, upgraded->pending);
        if (written.is_err()) co_return Err(ConnectionError { ConnectionErrorKind::Io });
        if (wait_for_close) {
            auto buffer = rstd::bytes::BytesMut::with_capacity(usize(16));
            auto read   = co_await rstd::async::io::read(upgraded->stream, buffer);
            if (read.is_err()) co_return Err(ConnectionError { ConnectionErrorKind::Io });
        }
        co_return Ok(empty {});
    }
};
auto upgraded_server(rstd::net::TcpListener listener, rstd::net::SocketAddr address, bool wait)
    -> rstd::async::coro<bool> {
    auto         stop = Shutdown::make().unwrap();
    ServerLimits limits;
    limits.shutdown_timeout = rstd::time::Duration::from_millis(u64(5));
    auto task               = rstd::async::AbortOnDropHandle { rstd::async::spawn(serve(
        rstd::move(listener), rstd::sync::Arc<UpgradeEcho>::make(wait), stop.clone(), limits)) };
    auto connected          = co_await rstd::net::TcpStream::connect(address);
    if (connected.is_err()) co_return false;
    auto client = rstd::move(connected).unwrap();
    auto bytes  = rstd::bytes::Bytes::copy_from_slice(
        "GET /ws HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: sample\r\n\r\nhello"_str
            .as_bytes());
    if ((co_await rstd::async::io::write_all(client, bytes)).is_err()) co_return false;
    auto expected =
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: sample\r\n\r\nhello"_str;
    auto buffer = rstd::bytes::BytesMut::with_capacity(expected.len());
    if ((co_await rstd::async::io::read_exact(client, buffer, expected.len())).is_err() ||
        buffer.as_slice() != expected.as_bytes())
        co_return false;
    if (stop.request_stop().is_err()) co_return false;
    auto joined = co_await rstd::move(task);
    if (joined.is_err() || joined->is_err()) co_return false;
    auto report = rstd::move(*joined).unwrap();
    buffer.clear();
    auto eof = co_await rstd::async::io::read(client, buffer);
    co_return report.accepted == usize(1) && report.failed == usize() &&
        report.cancelled == usize(wait ? 1 : 0) && eof.is_ok() && *eof == usize();
}
struct Gated {
    rstd::async::Notify                  entered;
    rstd::async::Notify                  release;
    rstd::sync::atomic::Atomic<unsigned> dropped { 0 };
    Gated(rstd::async::Notify first, rstd::async::Notify second)
        : entered(rstd::move(first)), release(rstd::move(second)) {}
    struct Guard {
        const Gated& owner;
        ~Guard() { (void)owner.dropped.fetch_add(1); }
    };
    auto operator()(Connection& connection, const RequestHead&, const Shutdown&) const
        -> rstd::async::coro<Result<empty, ConnectionError>> {
        Guard guard { *this };
        (void)entered.notifier().notify();
        auto ready = co_await release.notified();
        if (ready.is_err())
            co_return Err(ConnectionError {
                ConnectionErrorKind::Io, None(), None(), Some(rstd::move(ready).unwrap_err()) });
        lihttpto::Response response;
        response.body = rstd::bytes::Bytes::copy_from_slice("ok"_str.as_bytes());
        co_return co_await connection.respond(response, true);
    }
};
auto request(rstd::net::TcpStream& stream) -> rstd::async::coro<bool> {
    auto wire = rstd::bytes::Bytes::copy_from_slice(
        "GET /api/health HTTP/1.1\r\nHost: notebook.test\r\n\r\n"_str.as_bytes());
    co_return (co_await rstd::async::io::write_all(stream, wire)).is_ok();
}
auto response(rstd::net::TcpStream& stream) -> rstd::async::coro<bool> {
    auto expected = "HTTP/1.1 200 \r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"_str;
    auto bytes    = rstd::bytes::BytesMut::with_capacity(expected.len());
    auto read     = co_await rstd::async::io::read_exact(stream, bytes, expected.len());
    co_return read.is_ok() && rstd::str_::from_utf8(bytes.as_slice()).unwrap() == expected;
}
auto roundtrip(rstd::net::TcpListener listener, rstd::net::SocketAddr address)
    -> rstd::async::coro<bool> {
    auto stop      = Shutdown::make().unwrap();
    auto task      = rstd::async::AbortOnDropHandle { rstd::async::spawn(
        serve(rstd::move(listener), rstd::sync::Arc<Echo>::make(), stop.clone())) };
    auto connected = co_await rstd::net::TcpStream::connect(address);
    if (connected.is_err()) co_return false;
    auto stream = rstd::move(connected).unwrap();
    if (! (co_await request(stream)) || ! (co_await response(stream))) co_return false;
    if (stop.request_stop().is_err()) co_return false;
    auto report = co_await rstd::move(task);
    if (report.is_err() || report->is_err()) co_return false;
    auto refused = co_await rstd::net::TcpStream::connect(address);
    co_return refused.is_err() && report->unwrap().accepted == usize(1);
}
auto bounded(rstd::net::TcpListener listener, rstd::net::SocketAddr address)
    -> rstd::async::coro<bool> {
    auto         stop = Shutdown::make().unwrap();
    auto         gate = rstd::sync::Arc<Gated>::make(rstd::async::Notify::make().unwrap(),
                                                     rstd::async::Notify::make().unwrap());
    ServerLimits limits;
    limits.connections = usize(1);
    auto task          = rstd::async::AbortOnDropHandle { rstd::async::spawn(
        serve(rstd::move(listener), gate.clone(), stop.clone(), limits)) };
    auto a             = (co_await rstd::net::TcpStream::connect(address)).unwrap();
    if (! (co_await request(a))) co_return false;
    if ((co_await gate->entered.notified()).is_err()) co_return false;
    auto b = (co_await rstd::net::TcpStream::connect(address)).unwrap();
    if (! (co_await request(b))) co_return false;
    auto early = co_await rstd::async::timeout(gate->entered.notified(),
                                               rstd::time::Duration::from_millis(u64(5)));
    if (early.is_ok()) co_return false;
    (void)gate->release.notifier().notify();
    if (! (co_await response(a))) co_return false;
    if ((co_await gate->entered.notified()).is_err()) co_return false;
    (void)stop.request_stop();
    (void)gate->release.notifier().notify();
    if (! (co_await response(b))) co_return false;
    auto report = co_await rstd::move(task);
    if (report.is_err() || report->is_err()) co_return false;
    auto done = rstd::move(*report).unwrap();
    co_return done.accepted == usize(2) && done.cancelled == usize() && done.failed == usize() &&
        gate->dropped.load() == 2;
}
auto forced(rstd::net::TcpListener listener, rstd::net::SocketAddr address)
    -> rstd::async::coro<bool> {
    auto         stop = Shutdown::make().unwrap();
    auto         gate = rstd::sync::Arc<Gated>::make(rstd::async::Notify::make().unwrap(),
                                                     rstd::async::Notify::make().unwrap());
    ServerLimits limits;
    limits.shutdown_timeout = rstd::time::Duration::from_millis(u64(2));
    auto task               = rstd::async::AbortOnDropHandle { rstd::async::spawn(
        serve(rstd::move(listener), gate.clone(), stop.clone(), limits)) };
    auto stream             = (co_await rstd::net::TcpStream::connect(address)).unwrap();
    if (! (co_await request(stream))) co_return false;
    if ((co_await gate->entered.notified()).is_err()) co_return false;
    (void)stop.request_stop();
    auto report = co_await rstd::move(task);
    if (report.is_err() || report->is_err()) co_return false;
    co_return report->unwrap().cancelled == usize(1) && gate->dropped.load() == 1;
}
auto abort_server(rstd::net::TcpListener listener, rstd::net::SocketAddr address)
    -> rstd::async::coro<bool> {
    auto stop   = Shutdown::make().unwrap();
    auto gate   = rstd::sync::Arc<Gated>::make(rstd::async::Notify::make().unwrap(),
                                               rstd::async::Notify::make().unwrap());
    auto task   = rstd::async::AbortOnDropHandle { rstd::async::spawn(
        serve(rstd::move(listener), gate.clone(), stop.clone())) };
    auto stream = (co_await rstd::net::TcpStream::connect(address)).unwrap();
    if (! (co_await request(stream))) co_return false;
    if ((co_await gate->entered.notified()).is_err()) co_return false;
    task.abort();
    auto result = co_await rstd::move(task);
    co_return result.is_err() && stop.requested() && gate->dropped.load() == 1;
}
struct MissingResponse {
    auto operator()(Connection&, const RequestHead&, const Shutdown&) const
        -> rstd::async::coro<Result<empty, ConnectionError>> {
        co_return Ok(empty {});
    }
};
auto missing_response(rstd::net::TcpListener listener, rstd::net::SocketAddr address)
    -> rstd::async::coro<bool> {
    auto stop   = Shutdown::make().unwrap();
    auto task   = rstd::async::AbortOnDropHandle { rstd::async::spawn(
        serve(rstd::move(listener), rstd::sync::Arc<MissingResponse>::make(), stop.clone())) };
    auto stream = (co_await rstd::net::TcpStream::connect(address)).unwrap();
    if (! (co_await request(stream))) co_return false;
    auto buffer = rstd::bytes::BytesMut::with_capacity(usize(1));
    auto eof    = co_await rstd::async::io::read(stream, buffer);
    if (eof.is_err() || *eof != usize()) co_return false;
    (void)stop.request_stop();
    auto report = co_await rstd::move(task);
    co_return report.is_ok() && report->is_ok() && report->unwrap().failed == usize(1);
}
template<typename F>
void check(F scenario, bool multiple = false) {
    auto listener =
        rstd::net::TcpListener::bind(rstd::net::SocketAddr::ipv4_loopback(u16())).unwrap();
    auto address = listener.local_addr().unwrap();
    auto builder = multiple ? rstd::async::RuntimeBuilder::multi_thread()
                            : rstd::async::RuntimeBuilder::current_thread();
    if (multiple) builder.worker_threads(usize(2));
    auto runtime = builder.enable_all().build().unwrap();
    auto task =
        rstd::async::AbortOnDropHandle { runtime.spawn(scenario(rstd::move(listener), address)) };
    auto result = runtime.block_on(
        rstd::async::timeout(rstd::move(task), rstd::time::Duration::from_secs(u64(5))));
    ASSERT_TRUE(result.is_ok());
    ASSERT_TRUE(result->is_ok());
    EXPECT_TRUE(**result);
}
} // namespace
TEST(Server, DispatchesAndStopsListening) {
    check(roundtrip);
}
TEST(Server, BoundsConnectionsAndCompletesActiveResponseDuringShutdown) {
    check(bounded);
}
TEST(Server, CancelsAfterGraceAndWaitsForHandlerCleanup) {
    check(forced);
}
TEST(Server, AbortingServeCancelsOwnedHandlers) {
    check(abort_server);
}
TEST(Server, MissingResponseClosesConnectionAndReportsFailure) {
    check(missing_response);
}
TEST(Server, MultiThreadDispatchAndShutdown) {
    check(roundtrip, true);
}
TEST(Server, MultiThreadGraceCancellation) {
    check(forced, true);
}
TEST(ServerUpgrade, HandoffEndsHttpDispatch) {
    check([](auto listener, auto address) {
        return upgraded_server(rstd::move(listener), address, false);
    });
}
TEST(ServerUpgrade, ShutdownCancelsUpgradedHandler) {
    check([](auto listener, auto address) {
        return upgraded_server(rstd::move(listener), address, true);
    });
}
