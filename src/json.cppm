export module liserveto:json;
export import :endpoint;
export import rstd.json;
using namespace rstd::prelude;
using namespace rstd::literals;

export namespace liserveto
{
struct JsonBody {
    rstd::json::Value value;
    lihttpto::Headers trailers;
};
} // namespace liserveto

namespace liserveto
{
auto parse_json_body(Result<CollectedBody, BodyError> collected,
                     rstd::json::ParseOptions         options) noexcept(! rstd::panic_::can_unwind)
    -> Result<JsonBody, Error> {
    if (collected.is_err()) return Err(Error { ErrorKind::Body, Some(collected.unwrap_err()) });
    auto text = rstd::str_::from_utf8(collected->data.as_slice());
    if (text.is_err()) return Err(Error { ErrorKind::InvalidRequest });
    auto parsed = rstd::json::from_str(*text, options);
    if (parsed.is_err()) return Err(Error { ErrorKind::InvalidRequest });
    return Ok(JsonBody { rstd::move(parsed).unwrap(), rstd::move(collected->trailers) });
}
} // namespace liserveto

export namespace liserveto
{
auto read_json(Request& request, u64 limit, rstd::json::ParseOptions options = {})
    -> rstd::async::coro<Result<JsonBody, Error>> {
    co_return parse_json_body(co_await request.collect(limit), options);
}

enum class JsonContentType
{
    First,
    Unique
};
struct JsonObjectOptions {
    u64                      limit;
    rstd::json::ParseOptions parse {};
    JsonContentType          content_type = JsonContentType::Unique;
};
auto json_content_type(const lihttpto::Headers& headers,
                       JsonContentType          selection =
                           JsonContentType::Unique) noexcept(! rstd::panic_::can_unwind) -> bool {
    Option<ref<str>> text;
    if (selection == JsonContentType::Unique) {
        auto value = headers.get_unique_text("Content-Type"_str);
        if (value.is_err()) return false;
        text = rstd::move(value).unwrap();
    } else if (auto field = headers.get("Content-Type"_str); field) {
        auto value = rstd::str_::from_utf8((*field)->as_slice());
        if (value.is_err()) return false;
        text = Some(*value);
    }
    if (! text) return false;
    auto media = lihttpto::MediaType::parse(*text);
    return media.is_ok() && media->matches("application"_str, "json"_str);
}
template<class T = rstd::json::Value>
auto read_json_object(Request& request, JsonObjectOptions options)
    -> rstd::async::coro<Result<T, Error>> {
    if (! json_content_type(request.headers(), options.content_type))
        co_return Err(Error { ErrorKind::InvalidRequest });
    auto body = parse_json_body(co_await request.collect(options.limit), options.parse);
    if (body.is_err()) co_return Err(body.unwrap_err());
    if (! body->value.is_object()) co_return Err(Error { ErrorKind::InvalidRequest });
    if constexpr (rstd::mtp::same_as<T, rstd::json::Value>) {
        co_return Ok(rstd::move(body).unwrap().value);
    } else {
        auto input = rstd::json::decode_value<T>(body->value);
        if (input.is_err()) co_return Err(Error { ErrorKind::InvalidRequest });
        co_return Ok(rstd::move(input).unwrap());
    }
}
template<class T, class H, class Reject>
auto json_endpoint(JsonObjectOptions options, H handler, Reject reject) -> Endpoint {
    return Endpoint::make([options, handler = rstd::move(handler), reject = rstd::move(reject)](
                              Request request) -> rstd::async::coro<ResponseResult> {
        auto input = co_await read_json_object<T>(request, options);
        if (input.is_err()) co_return reject(input.unwrap_err());
        const auto& parts = request;
        using Output      = decltype(handler(parts, rstd::move(input).unwrap()));
        if constexpr (rstd::async::AwaitableInput<Output>)
            co_return co_await handler(parts, rstd::move(input).unwrap());
        else
            co_return handler(parts, rstd::move(input).unwrap());
    });
}
auto json_response(const rstd::json::Value& value) -> Response {
    auto text     = rstd::json::to_string(value);
    auto response = Response::bytes(rstd::bytes::Bytes::copy_from_slice(text.as_str().as_bytes()));
    response.head.headers.add("Content-Type"_str, "application/json"_str).unwrap();
    return response;
}
} // namespace liserveto
