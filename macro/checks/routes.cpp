import liserveto;
import rstd.serde;

using namespace rstd::prelude;
using namespace rstd::literals;
using namespace liserveto;

namespace services
{
struct Service {
    String name;
};

auto save_preset_endpoint(Service&) -> Endpoint;
} // namespace services

namespace presets
{
struct [[pmacro::derive("serde::derive"), pmacro::helper("serde::derive", decode_only)]]
PresetSave {
    String name;
};

[[pmacro::attr("liserveto::route", "PUT", "/presets/{preset}")]]
auto save_preset_endpoint(const services::Service& service,
                          String                   action = String::make("save"_str)) -> Endpoint {
    return json_endpoint<PresetSave>(
        { u64(1024) },
        [name   = service.name.clone(),
         action = rstd::move(action)](const Request& request, PresetSave input) -> ResponseResult {
            auto id = rstd::str_::from_utf8(request.parameter("preset"_str).unwrap());
            if (id.is_err()) return Err(Error { ErrorKind::InvalidRequest });
            return Ok(json_response(rstd::json::Value::String(
                rstd::format("{}:{}:{}:{}", name, action, *id, input.name))));
        },
        [](Error error) -> ResponseResult {
            return Err(error);
        });
}
[[pmacro::attr("liserveto::route", "bad method", "/invalid")]]
auto invalid_method_endpoint() -> Endpoint {
    return Endpoint::make([](Request) -> rstd::async::coro<ResponseResult> {
        co_return Ok(Response {});
    });
}
} // namespace presets

auto main() -> int {
    Router            router;
    services::Service service { String::make("service"_str) };
    presets::register_save_preset_endpoint(router, service).unwrap();
    if (presets::register_invalid_method_endpoint(router).unwrap_err() != RouteError::InvalidMethod)
        return 3;
    if (presets::register_save_preset_endpoint(router, service, String::make("duplicate"_str))
            .unwrap_err() != RouteError::Duplicate)
        return 1;

    lihttpto::RequestHeadDecoder decoder;
    decoder
        .feed(
            "PUT /presets/alpha HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n\r\n"_str
                .as_bytes())
        .unwrap();
    auto body =
        Body::from_bytes(rstd::bytes::Bytes::copy_from_slice(R"({"name":"demo"})"_str.as_bytes()));
    Request request(decoder.take().unwrap(),
                    IncomingBody::from_body(rstd::move(body)),
                    Shutdown::make().unwrap());
    auto    runtime  = rstd::async::RuntimeBuilder::current_thread().enable_all().build().unwrap();
    auto    response = runtime.block_on(router.call(rstd::move(request))).unwrap();
    auto    result   = runtime.block_on(response.body.collect(u64(1024))).unwrap();
    return result.data.as_slice() == R"("service:save:alpha:demo")"_str.as_bytes() ? 0 : 2;
}
