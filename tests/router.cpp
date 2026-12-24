#include <rstd/test/gtest.hpp>
import liserveto;
using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liserveto;

static_assert(noexcept(rstd::mtp::declval<const Shutdown&>().requested()) ==
              ! rstd::panic_::can_unwind);
static_assert(noexcept(Next(rstd::mtp::declval<Endpoint>())));
static_assert(! noexcept(rstd::mtp::declval<Next&>().call(rstd::mtp::declval<Request>())));
static_assert(noexcept(rstd::mtp::declval<const Request&>().extension<String>()) ==
              ! rstd::panic_::can_unwind);
static_assert(noexcept(rstd::mtp::declval<const Request&>().parameter(
                  rstd::mtp::declval<ref<str>>())) == ! rstd::panic_::can_unwind);

static_assert(noexcept(liserveto::get(rstd::mtp::declval<Endpoint>())) ==
              ! rstd::panic_::can_unwind);
static_assert(noexcept(rstd::mtp::declval<Router&>().route(rstd::mtp::declval<ref<str>>(),
                                                           rstd::mtp::declval<MethodRouter>())) ==
              ! rstd::panic_::can_unwind);
static_assert(noexcept(rstd::mtp::declval<Router&>().merge(rstd::mtp::declval<Router>())) ==
              ! rstd::panic_::can_unwind);

auto router_request(ref<str> target, ref<str> method = "GET"_str) -> Request {
    auto line = rstd::format("{} {} HTTP/1.1\r\nHost: local\r\n\r\n", method, target);
    lihttpto::RequestHeadDecoder decoder;
    decoder.feed(line.as_str().as_bytes()).unwrap();
    return Request(
        decoder.take().unwrap(), IncomingBody::from_body(Body {}), Shutdown::make().unwrap());
}
auto router_text(ref<str> value) -> Endpoint {
    return Endpoint::make(
        [value = String::make(value)](Request) -> rstd::async::coro<ResponseResult> {
            co_return Ok(
                Response::bytes(rstd::bytes::Bytes::copy_from_slice(value.as_str().as_bytes())));
        });
}
TEST(Router, RegistrationErrorsAndMethodDispatch) {
    Router router;
    router.route("/users/{id}"_str, get(router_text("id"_str)).post(router_text("post"_str)))
        .unwrap();
    EXPECT_EQ(router.get("/users/{id}"_str, router_text("again"_str)).unwrap_err(),
              RouteError::Duplicate);
    EXPECT_EQ(router.post("/users/{name}"_str, router_text("name"_str)).unwrap_err(),
              RouteError::ParameterConflict);
    EXPECT_EQ(router.get("/a/{*rest}/b"_str, router_text("bad"_str)).unwrap_err(),
              RouteError::InvalidPattern);
    EXPECT_EQ(router.get("/a/{id}/{id}"_str, router_text("bad"_str)).unwrap_err(),
              RouteError::ParameterConflict);
    EXPECT_EQ(
        router.route("/repeated"_str, get(router_text("first"_str)).get(router_text("second"_str)))
            .unwrap_err(),
        RouteError::Duplicate);
    router.get("/users/new"_str, router_text("new"_str)).unwrap();
    auto runtime  = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto response = runtime.block_on(router.call(router_request("/users/new"_str))).unwrap();
    EXPECT_EQ(runtime.block_on(response.body.collect(u64(20))).unwrap().data.as_slice(),
              "new"_str.as_bytes());
    auto wrong =
        runtime.block_on(router.call(router_request("/users/new"_str, "POST"_str))).unwrap();
    EXPECT_EQ(wrong.head.status.value(), u16(405));
    EXPECT_EQ(*wrong.head.headers.get_unique_text("Allow"_str).unwrap(), "GET, HEAD"_str);
    auto head =
        runtime.block_on(router.call(router_request("/users/new"_str, "HEAD"_str))).unwrap();
    EXPECT_EQ(head.head.status.value(), u16(200));
    auto options =
        runtime.block_on(router.call(router_request("/users/new"_str, "OPTIONS"_str))).unwrap();
    EXPECT_EQ(options.head.status.value(), u16(405));
    auto missing = runtime.block_on(router.call(router_request("/missing"_str))).unwrap();
    EXPECT_EQ(missing.head.status.value(), u16(404));
}
TEST(Router, DispatchesDeleteAndCaseSensitiveExtensionMethods) {
    Router router({ .automatic_options = true });
    router.route("/items"_str, get(router_text("read"_str)).delete_(router_text("removed"_str)))
        .unwrap();
    router
        .route("/items"_str,
               on(lihttpto::Method::parse("PROPFIND"_str).unwrap(), router_text("found"_str)))
        .unwrap();
    EXPECT_EQ(router
                  .route(lihttpto::Method::parse("DELETE"_str).unwrap(),
                         "/items"_str,
                         router_text("duplicate"_str))
                  .unwrap_err(),
              RouteError::Duplicate);

    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto call    = [&](ref<str> method) {
        return runtime.block_on(router.call(router_request("/items"_str, method))).unwrap();
    };
    auto removed = call("DELETE"_str);
    EXPECT_EQ(runtime.block_on(removed.body.collect(u64(16))).unwrap().data.as_slice(),
              "removed"_str.as_bytes());
    auto found = call("PROPFIND"_str);
    EXPECT_EQ(runtime.block_on(found.body.collect(u64(16))).unwrap().data.as_slice(),
              "found"_str.as_bytes());
    for (auto method : array<ref<str>, 2> { "delete"_str, "propfind"_str }) {
        auto wrong = call(method);
        EXPECT_EQ(wrong.head.status.value(), u16(405));
        EXPECT_EQ(*wrong.head.headers.get_unique_text("Allow"_str).unwrap(),
                  "GET, HEAD, DELETE, PROPFIND, OPTIONS"_str);
    }
    auto automatic = call("OPTIONS"_str);
    EXPECT_EQ(automatic.head.status.value(), u16(204));
    EXPECT_EQ(*automatic.head.headers.get_unique_text("Allow"_str).unwrap(),
              "GET, HEAD, DELETE, PROPFIND, OPTIONS"_str);
}
TEST(Router, DecodedParametersNestedMountAndOriginalTarget) {
    Router child;
    child
        .get("/{id}"_str, Endpoint::make([](Request request) -> rstd::async::coro<ResponseResult> {
                 auto value = request.parameter("id"_str).unwrap();
                 if (value != "a/b"_str.as_bytes() || request.target() != "/api/a%2Fb?q=yes"_str ||
                     request.path_size() != usize(1))
                     co_return Err(Error { ErrorKind::Internal });
                 co_return Ok(Response {});
             }))
        .unwrap();
    Router parent;
    parent.nest("/api"_str, rstd::move(child)).unwrap();
    parent.fallback(router_text("fallback"_str));
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(parent.call(router_request("/api/a%2Fb?q=yes"_str))).is_ok());
    auto boundary = runtime.block_on(parent.call(router_request("/apix/item"_str))).unwrap();
    EXPECT_EQ(runtime.block_on(boundary.body.collect(u64(20))).unwrap().data.as_slice(),
              "fallback"_str.as_bytes());
    auto nested_missing = runtime.block_on(parent.call(router_request("/api/a/b"_str))).unwrap();
    EXPECT_EQ(nested_missing.head.status.value(), u16(404));
}

TEST(Router, RequestExtensionsAreTypedAndOwnedByTheRequest) {
    auto request = router_request("/"_str);
    EXPECT_TRUE(request.extension<String>().is_none());
    request.insert_extension(String::make("old"_str));
    request.insert_extension(u32(42));
    request.insert_extension(String::make("new"_str));
    auto moved = rstd::move(request);
    EXPECT_EQ((**moved.extension<String>()).as_str(), "new"_str);
    EXPECT_EQ(**moved.extension<u32>(), u32(42));
    EXPECT_TRUE(router_request("/"_str).extension<u32>().is_none());
}

TEST(Router, MiddlewareOrderShortCircuitAndNextIsSingleUse) {
    auto     runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    Vec<int> trace;
    auto     endpoint =
        middleware(router_text("ok"_str),
                   [&](Request request, Next next) -> rstd::async::coro<ResponseResult> {
                       trace.push(1);
                       auto response = co_await next.call(rstd::move(request));
                       trace.push(2);
                       EXPECT_TRUE((co_await next.call(router_request("/"_str))).is_err());
                       co_return response;
                   });
    endpoint = middleware(rstd::move(endpoint),
                          [&](Request request, Next next) -> rstd::async::coro<ResponseResult> {
                              trace.push(0);
                              auto result = co_await next.call(rstd::move(request));
                              trace.push(3);
                              co_return result;
                          });
    EXPECT_TRUE(runtime.block_on(endpoint.call(router_request("/"_str))).is_ok());
    EXPECT_EQ(trace.as_slice(), (array<int, 4> { 0, 1, 2, 3 }.as_slice()));
    auto shorted =
        middleware(rstd::move(endpoint), [](Request, Next) -> rstd::async::coro<ResponseResult> {
            Response response;
            response.head.status = lihttpto::StatusCode::make(u16(401)).unwrap();
            co_return Ok(rstd::move(response));
        });
    EXPECT_EQ(runtime.block_on(shorted.call(router_request("/"_str))).unwrap().head.status.value(),
              u16(401));
    EXPECT_EQ(trace.len(), usize(4));
}
static auto borrowed_response(const Request& request) -> rstd::async::coro<ResponseResult> {
    if (request.target() != "/borrowed"_str) co_return Err(Error { ErrorKind::Internal });
    co_return Ok(Response {});
}
TEST(Router, EndpointDefersHandlerAndOwnsBorrowedRequest) {
    bool called  = false;
    auto handler = [&called](const Request& request) {
        called = true;
        return borrowed_response(request);
    };
    {
        auto dropped = Endpoint::make(handler).call(router_request("/ignored"_str));
    }
    EXPECT_FALSE(called);
    auto pending = Endpoint::make(handler).call(router_request("/borrowed"_str));
    EXPECT_FALSE(called);
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(rstd::move(pending)).is_ok());
    EXPECT_TRUE(called);
}

TEST(Router, EndpointCallOwnsCapturedStateBeforeFirstPoll) {
    Option<rstd::async::coro<ResponseResult>> pending;
    {
        auto endpoint = router_text("owned"_str);
        pending.insert(endpoint.call(router_request("/"_str)));
    }
    auto runtime  = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto response = runtime.block_on(pending.take().unwrap()).unwrap();
    EXPECT_EQ(runtime.block_on(response.body.collect(u64(10))).unwrap().data.as_slice(),
              "owned"_str.as_bytes());
    auto request = router_request("/"_str);
    EXPECT_TRUE(request.take_body().is_ok());
    EXPECT_EQ(request.take_body().unwrap_err(), BodyError::Protocol);
}

TEST(Router, ExplicitHeadOptionsAndCatchAllRootMount) {
    Router child;
    child.get("/"_str, router_text("index"_str)).unwrap();
    child
        .get("/{*path}"_str,
             Endpoint::make([](Request request) -> rstd::async::coro<ResponseResult> {
                 co_return Ok(Response::bytes(
                     rstd::bytes::Bytes::copy_from_slice(request.parameter("path"_str).unwrap())));
             }))
        .unwrap();
    child.route("/"_str, head(router_text("explicit-head"_str))).unwrap();
    child.route("/"_str, options(router_text("explicit-options"_str))).unwrap();
    Router parent;
    parent.nest("/assets"_str, rstd::move(child)).unwrap();
    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    for (auto target : array<ref<str>, 2> { "/assets"_str, "/assets/"_str }) {
        auto index = runtime.block_on(parent.call(router_request(target))).unwrap();
        EXPECT_EQ(runtime.block_on(index.body.collect(u64(32))).unwrap().data.as_slice(),
                  "index"_str.as_bytes());
    }
    for (auto method : array<ref<str>, 2> { "HEAD"_str, "OPTIONS"_str }) {
        auto result = runtime.block_on(parent.call(router_request("/assets"_str, method))).unwrap();
        auto expected = method == "HEAD"_str ? "explicit-head"_str : "explicit-options"_str;
        EXPECT_EQ(runtime.block_on(result.body.collect(u64(32))).unwrap().data.as_slice(),
                  expected.as_bytes());
    }
    auto rest = runtime.block_on(parent.call(router_request("/assets/a/b"_str))).unwrap();
    EXPECT_EQ(runtime.block_on(rest.body.collect(u64(32))).unwrap().data.as_slice(),
              "a/b"_str.as_bytes());
}

struct ReadyEndpointResponse {
    using Output = ResponseResult;
    auto poll(mut_ref<ReadyEndpointResponse>, rstd::task::Context&) -> rstd::task::Poll<Output> {
        return rstd::task::Poll<Output>::Ready(Output(Ok(Response {})));
    }
};
TEST(Router, EndpointAcceptsPollableFutureWithoutCoroWrapperAtCallSite) {
    auto endpoint = Endpoint::make([](Request) {
        return ReadyEndpointResponse {};
    });
    auto runtime  = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    EXPECT_TRUE(runtime.block_on(endpoint.call(router_request("/"_str))).is_ok());
}
TEST(Router, AsteriskTargetDoesNotAliasRootPath) {
    Router router;
    router.get("/"_str, router_text("root"_str)).unwrap();
    auto runtime  = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto response = runtime.block_on(router.call(router_request("*"_str, "OPTIONS"_str))).unwrap();
    EXPECT_EQ(response.head.status.value(), u16(404));
    router.fallback(router_text("asterisk"_str));
    auto handled = runtime.block_on(router.call(router_request("*"_str, "OPTIONS"_str))).unwrap();
    EXPECT_EQ(runtime.block_on(handled.body.collect(u64(32))).unwrap().data.as_slice(),
              "asterisk"_str.as_bytes());
}

TEST(Router, DispatchUsesWinningShapeAndBindsMethodFallback) {
    Router router({ .head_for_get = false, .automatic_options = false });
    auto   executed = false;
    router.get("/{*tail}"_str, router_text("catch-all"_str)).unwrap();
    router
        .get("/objects/{id}"_str, Endpoint::make([&](Request) -> rstd::async::coro<ResponseResult> {
                 executed = true;
                 co_return Ok(Response {});
             }))
        .unwrap();
    router.fallback(router_text("path-fallback"_str));
    router.method_not_allowed_fallback(
        Endpoint::make([](Request request) -> rstd::async::coro<ResponseResult> {
            auto id = request.parameter("id"_str);
            if (id.is_none() || *id != "a/b"_str.as_bytes() || ! request.take_body().is_ok())
                co_return Err(Error { ErrorKind::Internal });
            Response response;
            response.head.status = lihttpto::StatusCode::make(u16(403)).unwrap();
            co_return Ok(rstd::move(response));
        }));

    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    for (auto method : array<ref<str>, 3> { "HEAD"_str, "OPTIONS"_str, "PATCH"_str }) {
        auto result =
            runtime.block_on(router.call(router_request("/objects/a%2Fb?q=value"_str, method)));
        EXPECT_EQ(result.unwrap().head.status.value(), u16(403));
    }
    EXPECT_FALSE(executed);
    auto missed = runtime.block_on(router.call(router_request("*"_str, "OPTIONS"_str))).unwrap();
    EXPECT_EQ(runtime.block_on(missed.body.collect(u64(20))).unwrap().data.as_slice(),
              "path-fallback"_str.as_bytes());
}

TEST(Router, EscapedPathsPreserveLiteralsAndCapturesAcrossNestedMounts) {
    Router child({ .path = RoutePath::Escaped });
    child.get("/"_str, router_text("root"_str)).unwrap();
    child
        .get("/content/{id}/{*tail}"_str,
             Endpoint::make([](Request request) -> rstd::async::coro<ResponseResult> {
                 if (request.parameter("id"_str) != Some("a%2Fb"_str.as_bytes()) ||
                     request.parameter("tail"_str) != Some("%25/end/"_str.as_bytes()) ||
                     request.path_segment(usize(1)) != "a/b"_str.as_bytes())
                     co_return Err(Error { ErrorKind::Internal });
                 co_return Ok(Response {});
             }))
        .unwrap();
    Router router({ .path = RoutePath::Escaped });
    router.nest("/api"_str, rstd::move(child)).unwrap();

    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto request = router_request("/api/content/a%2Fb/%25/end/"_str);
    EXPECT_TRUE(runtime.block_on(router.call(rstd::move(request))).is_ok());
    auto wrong_prefix =
        runtime.block_on(router.call(router_request("/%61pi/content/value"_str))).unwrap();
    EXPECT_EQ(wrong_prefix.head.status.value(), u16(404));
    auto encoded =
        runtime.block_on(router.call(router_request("/api/%63ontent/value"_str))).unwrap();
    EXPECT_EQ(encoded.head.status.value(), u16(404));
    for (auto target : array<ref<str>, 2> { "/api"_str, "/api/"_str }) {
        auto result = runtime.block_on(router.call(router_request(target))).unwrap();
        EXPECT_EQ(runtime.block_on(result.body.collect(u64(10))).unwrap().data.as_slice(),
                  "root"_str.as_bytes());
    }
}

TEST(Router, MergeCombinesMethodsAndKeepsPathFallbacksScoped) {
    auto   reject = router_text("method-fallback"_str);
    Router reads;
    reads.route("/objects/{id}"_str, get(router_text("read"_str)).fallback(reject.clone()))
        .unwrap();
    Router writes;
    writes
        .route("/objects/{id}"_str,
               post(router_text("create"_str))
                   .patch(router_text("update"_str))
                   .head(router_text("head"_str))
                   .options(router_text("options"_str)))
        .unwrap();
    writes.route("/objects/static"_str, get(router_text("literal"_str))).unwrap();
    writes.fallback(router_text("path-fallback"_str));
    reads.merge(rstd::move(writes)).unwrap();

    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto call    = [&](ref<str> path, ref<str> method) {
        return runtime.block_on(reads.call(router_request(path, method))).unwrap();
    };
    auto read = call("/objects/item"_str, "GET"_str);
    EXPECT_EQ(runtime.block_on(read.body.collect(u64(32))).unwrap().data.as_slice(),
              "read"_str.as_bytes());
    auto changed = call("/objects/item"_str, "PATCH"_str);
    EXPECT_EQ(runtime.block_on(changed.body.collect(u64(32))).unwrap().data.as_slice(),
              "update"_str.as_bytes());
    auto head = call("/objects/item"_str, "HEAD"_str);
    EXPECT_EQ(runtime.block_on(head.body.collect(u64(32))).unwrap().data.as_slice(),
              "head"_str.as_bytes());
    auto opts = call("/objects/item"_str, "OPTIONS"_str);
    EXPECT_EQ(runtime.block_on(opts.body.collect(u64(32))).unwrap().data.as_slice(),
              "options"_str.as_bytes());
    auto rejected = call("/objects/item"_str, "DELETE"_str);
    EXPECT_EQ(runtime.block_on(rejected.body.collect(u64(32))).unwrap().data.as_slice(),
              "method-fallback"_str.as_bytes());

    auto literal = call("/objects/static"_str, "POST"_str);
    EXPECT_EQ(literal.head.status.value(), u16(405));
    EXPECT_EQ(*literal.head.headers.get_unique_text("Allow"_str).unwrap(), "GET, HEAD"_str);
    auto missing = call("/objects/"_str, "GET"_str);
    EXPECT_EQ(runtime.block_on(missing.body.collect(u64(32))).unwrap().data.as_slice(),
              "path-fallback"_str.as_bytes());
}

TEST(Router, MergeConflictsPreserveTheReceivingRouter) {
    Router router;
    router.route("/objects/{id}"_str, get(router_text("read"_str))).unwrap();
    Router conflicting;
    conflicting.route("/new"_str, get(router_text("new"_str))).unwrap();
    conflicting
        .route("/objects/{id}"_str, post(router_text("post"_str)).get(router_text("duplicate"_str)))
        .unwrap();
    EXPECT_EQ(router.merge(rstd::move(conflicting)).unwrap_err(), RouteError::Duplicate);

    Router wrong_parameters;
    wrong_parameters.route("/objects/{key}"_str, post(router_text("key"_str))).unwrap();
    EXPECT_EQ(router.merge(rstd::move(wrong_parameters)).unwrap_err(),
              RouteError::ParameterConflict);

    Router separate;
    separate.route("/objects/{key}/child"_str, post(router_text("child"_str))).unwrap();
    EXPECT_TRUE(router.merge(rstd::move(separate)).is_ok());
    EXPECT_EQ(router.merge(Router({ .path = RoutePath::Escaped })).unwrap_err(),
              RouteError::IncompatibleOptions);

    auto runtime = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto missing = runtime.block_on(router.call(router_request("/new"_str))).unwrap();
    EXPECT_EQ(missing.head.status.value(), u16(404));
    auto post =
        runtime.block_on(router.call(router_request("/objects/item"_str, "POST"_str))).unwrap();
    EXPECT_EQ(post.head.status.value(), u16(405));

    Router scoped_fallback;
    scoped_fallback.route("/objects/{id}"_str, MethodRouter {}.fallback(router_text("first"_str)))
        .unwrap();
    EXPECT_TRUE(router.merge(rstd::move(scoped_fallback)).is_ok());
    Router method_conflict;
    method_conflict.route("/objects/{id}"_str, MethodRouter {}.fallback(router_text("second"_str)))
        .unwrap();
    EXPECT_EQ(router.merge(rstd::move(method_conflict)).unwrap_err(), RouteError::FallbackConflict);

    router.fallback(router_text("first"_str));
    Router fallback_conflict;
    fallback_conflict.fallback(router_text("second"_str));
    EXPECT_EQ(router.merge(rstd::move(fallback_conflict)).unwrap_err(),
              RouteError::FallbackConflict);
}
