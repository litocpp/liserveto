export module liserveto:router;
export import :endpoint;

using namespace rstd::prelude;
using namespace rstd::literals;

enum class RoutePartKind
{
    Literal,
    Parameter,
    CatchAll
};
struct RoutePart {
    RoutePartKind kind;
    String        value;
};
struct RegisteredRoute {
    Vec<RoutePart>      parts;
    Option<String>      method;
    liserveto::Endpoint endpoint;
    bool                prefix {};
};

export namespace liserveto
{
enum class RouteError
{
    InvalidPattern,
    InvalidMethod,
    Duplicate,
    ParameterConflict
};

enum class RoutePath
{
    Decoded,
    Escaped
};

struct RouterOptions {
    RoutePath path              = RoutePath::Decoded;
    bool      head_for_get      = true;
    bool      automatic_options = true;
};
} // namespace liserveto

auto parse_route_pattern(ref<str> pattern) -> Result<Vec<RoutePart>, liserveto::RouteError> {
    using liserveto::RouteError;
    if (! pattern.starts_with("/"_str)) return Err(RouteError::InvalidPattern);
    Vec<RoutePart> parts;
    if (pattern == "/"_str) return Ok(rstd::move(parts));
    usize start(1);
    for (;;) {
        auto end = start;
        while (end < pattern.len() && pattern.as_bytes()[end] != u8('/')) ++end;
        auto text  = pattern.get(start, end).unwrap();
        auto kind  = RoutePartKind::Literal;
        auto value = text;
        if (text.starts_with("{"_str) && text.ends_with("}"_str)) {
            value = text.get(usize(1), text.len() - usize(1)).unwrap();
            kind  = RoutePartKind::Parameter;
            if (value.starts_with("*"_str)) {
                kind  = RoutePartKind::CatchAll;
                value = value.get(usize(1), value.len()).unwrap();
                if (end != pattern.len()) return Err(RouteError::InvalidPattern);
            }
            if (value.is_empty()) return Err(RouteError::InvalidPattern);
            for (auto byte : value.as_bytes())
                if (! rstd::ascii::is_alnum(byte) && byte != u8('_'))
                    return Err(RouteError::InvalidPattern);
            for (const auto& part : parts)
                if (part.kind != RoutePartKind::Literal && part.value == value)
                    return Err(RouteError::ParameterConflict);
        } else
            for (auto byte : text.as_bytes())
                if (byte == u8('{') || byte == u8('}') || byte == u8('?') || byte == u8('#') ||
                    byte == u8('%'))
                    return Err(RouteError::InvalidPattern);
        parts.push({ kind, String::make(value) });
        if (end == pattern.len()) break;
        start = end + usize(1);
    }
    return Ok(rstd::move(parts));
}
class RouteSegments {
    const lihttpto::RequestTarget& target_;
    usize                          offset_;
    Vec<ref<str>>                  escaped_;

public:
    RouteSegments(const lihttpto::RequestTarget& target, usize offset, liserveto::RoutePath mode)
        : target_(target), offset_(offset) {
        auto path = target_.escaped_path.as_str();
        if (mode != liserveto::RoutePath::Escaped || ! path.contains("%"_str)) return;
        auto relative = path.strip_prefix("/"_str);
        if (relative.is_none()) return;
        auto tail = *relative;
        while (auto split = tail.split_once("/"_str)) {
            escaped_.push(ref<str>(split->get<0>()));
            tail = split->get<1>();
        }
        escaped_.push(rstd::move(tail));
    }
    auto size() const -> usize {
        auto count = escaped_.is_empty() ? target_.segments.len() : escaped_.len();
        if (offset_ >= count) return usize();
        auto remaining = count - offset_;
        return remaining == usize(1) && segment(usize()).is_empty() ? usize() : remaining;
    }
    auto segment(usize index) const -> slice<u8> {
        return escaped_.is_empty() ? target_.segments[offset_ + index].as_slice()
                                   : escaped_[offset_ + index].as_bytes();
    }
};

auto route_matches(const RegisteredRoute& route, const RouteSegments& path) -> bool {
    usize index {};
    for (const auto& part : route.parts) {
        if (part.kind == RoutePartKind::CatchAll) return true;
        if (index == path.size()) return false;
        if (part.kind == RoutePartKind::Literal &&
            part.value.as_str().as_bytes() != path.segment(index))
            return false;
        ++index;
    }
    return route.prefix || index == path.size();
}
auto route_precedence(const RegisteredRoute& left, const RegisteredRoute& right) -> int {
    auto length = rstd::cmp::max(left.parts.len(), right.parts.len()) + usize(1);
    auto rank   = [](const RegisteredRoute& route, usize index) {
        if (index >= route.parts.len()) return route.prefix ? 0 : 4;
        switch (route.parts[index].kind) {
        case RoutePartKind::Literal: return 3;
        case RoutePartKind::Parameter: return 2;
        case RoutePartKind::CatchAll: return 1;
        }
        return 0;
    };
    for (usize index {}; index < length; ++index) {
        auto difference = rank(left, index) - rank(right, index);
        if (difference != 0) return difference;
    }
    return 0;
}

struct PreparedRoute {
    liserveto::Endpoint            endpoint;
    Vec<liserveto::RouteParameter> parameters;
    usize                          path_offset;
};

auto prepare_route(const RegisteredRoute& shape,
                   const RouteSegments&   path,
                   liserveto::Endpoint    endpoint) -> PreparedRoute {
    Vec<liserveto::RouteParameter> parameters;
    usize                          index {};
    for (const auto& part : shape.parts) {
        if (part.kind == RoutePartKind::Parameter)
            parameters.push({ part.value.clone(), Vec<u8>::from(path.segment(index)) });
        if (part.kind == RoutePartKind::CatchAll) {
            Vec<u8> bytes;
            for (usize i = index; i < path.size(); ++i) {
                if (i != index) bytes.push(u8('/'));
                for (auto byte : path.segment(i)) bytes.push(u8(byte));
            }
            parameters.push({ part.value.clone(), rstd::move(bytes) });
            break;
        }
        ++index;
    }
    return { rstd::move(endpoint), rstd::move(parameters), shape.prefix ? index : usize() };
}

export namespace liserveto
{
class Router {
    Vec<RegisteredRoute> routes_;
    Option<Endpoint>     fallback_;
    Option<Endpoint>     method_fallback_;
    RouterOptions        options_;
    auto insert(ref<str> pattern, Option<String> method, Endpoint endpoint, bool prefix)
        -> Result<empty, RouteError> {
        auto parsed = parse_route_pattern(pattern);
        if (parsed.is_err()) return Err(parsed.unwrap_err());
        auto parts = rstd::move(parsed).unwrap();
        if (prefix)
            for (const auto& part : parts)
                if (part.kind != RoutePartKind::Literal) return Err(RouteError::InvalidPattern);
        for (const auto& route : routes_) {
            bool same   = true;
            auto common = rstd::min(route.parts.len(), parts.len());
            for (usize i {}; i < common; ++i) {
                if (route.parts[i].kind != parts[i].kind ||
                    (parts[i].kind == RoutePartKind::Literal &&
                     route.parts[i].value != parts[i].value)) {
                    same = false;
                    break;
                }
                if (parts[i].kind != RoutePartKind::Literal &&
                    route.parts[i].value != parts[i].value)
                    return Err(RouteError::ParameterConflict);
            }
            if (same && route.parts.len() == parts.len() && route.prefix == prefix &&
                route.method == method)
                return Err(RouteError::Duplicate);
        }
        routes_.push({ rstd::move(parts), rstd::move(method), rstd::move(endpoint), prefix });
        return Ok(empty {});
    }

    auto resolve(const lihttpto::RequestHead& head, usize offset) const -> Option<PreparedRoute> {
        const auto& target = head.line.resource;
        if (target.form != lihttpto::TargetForm::Origin &&
            target.form != lihttpto::TargetForm::Absolute)
            return None();
        RouteSegments path(target, offset, options_.path);
        auto          method = head.line.method.as_str();
        Option<usize> shape;
        Option<usize> selected;
        Option<usize> get;
        Vec<ref<str>> allow;
        auto          add = [&](ref<str> value) {
            for (const auto& item : allow)
                if (item == value) return;
            allow.push(rstd::move(value));
        };
        for (usize index {}; index < routes_.len(); ++index) {
            const auto& route = routes_[index];
            if (! route_matches(route, path)) continue;
            auto precedence = shape ? route_precedence(route, routes_[*shape]) : 1;
            if (precedence < 0) continue;
            if (precedence > 0) {
                shape    = Some(index);
                selected = None();
                get      = None();
                allow.clear();
            }
            if (route.prefix) {
                selected = Some(index);
                continue;
            }
            add(route.method->as_str());
            if (options_.head_for_get && *route.method == "GET"_str) {
                get = Some(index);
                add("HEAD"_str);
            }
            if (*route.method == method) selected = Some(index);
        }
        if (! shape) return None();
        if (! selected && method == "HEAD"_str) selected = get;
        if (selected) {
            const auto& route = routes_[*selected];
            return Some(prepare_route(route, path, route.endpoint.clone()));
        }

        const bool automatic_options = options_.automatic_options && method == "OPTIONS"_str;
        if (method_fallback_.is_some() && ! automatic_options)
            return Some(prepare_route(routes_[*shape], path, method_fallback_->clone()));

        if (options_.automatic_options) add("OPTIONS"_str);
        String methods;
        for (const auto& item : allow) {
            if (! methods.is_empty()) methods.push_str(", "_str);
            methods.push_str(item);
        }
        return Some(PreparedRoute {
            Endpoint::make([methods = rstd::move(methods),
                            automatic_options](Request) -> rstd::async::coro<ResponseResult> {
                Response response;
                response.head.status =
                    lihttpto::StatusCode::make(automatic_options ? u16(204) : u16(405)).unwrap();
                response.head.headers.add("Allow"_str, methods.as_str()).unwrap();
                co_return Ok(rstd::move(response));
            }),
            {},
            {} });
    }
    static void bind(Request& request, Vec<RouteParameter> parameters, usize offset) {
        for (auto& parameter : parameters) request.parameters_.push(rstd::move(parameter));
        request.path_offset_ += offset;
    }

public:
    Router() = default;
    explicit Router(RouterOptions options): options_(options) {}

    // Finish registration before sharing the router between concurrent calls.
    auto route(ref<str> method, ref<str> pattern, Endpoint endpoint) -> Result<empty, RouteError> {
        if (lihttpto::Method::parse(method).is_err()) return Err(RouteError::InvalidMethod);
        return insert(pattern, Some(String::make(method)), rstd::move(endpoint), false);
    }
    auto get(ref<str> pattern, Endpoint endpoint) -> Result<empty, RouteError> {
        return route("GET"_str, pattern, rstd::move(endpoint));
    }
    auto post(ref<str> pattern, Endpoint endpoint) -> Result<empty, RouteError> {
        return route("POST"_str, pattern, rstd::move(endpoint));
    }
    auto mount(ref<str> pattern, Endpoint endpoint) -> Result<empty, RouteError> {
        return insert(pattern, None(), rstd::move(endpoint), true);
    }
    auto nest(ref<str> pattern, Router router) -> Result<empty, RouteError> {
        return mount(pattern, rstd::move(router).into_endpoint());
    }
    void fallback(Endpoint endpoint) { fallback_ = Some(rstd::move(endpoint)); }
    void method_not_allowed_fallback(Endpoint endpoint) {
        method_fallback_ = Some(rstd::move(endpoint));
    }
    // A selected endpoint is bound to this request method and target. A path miss leaves
    // ownership with the caller even when this Router has an ordinary fallback.
    auto select_endpoint(const lihttpto::RequestHead& head) const -> Option<Endpoint> {
        auto selected = resolve(head, usize());
        if (selected.is_none()) return None();
        return Some(Endpoint::make([selected = rstd::move(selected).unwrap(),
                                    method   = String::make(head.line.method.as_str()),
                                    target   = String::make(head.line.target.as_str())](
                                       Request request) -> rstd::async::coro<ResponseResult> {
            if (request.path_offset_ != usize() || request.target() != target.as_str() ||
                request.head().line.method.as_str() != method.as_str())
                co_return Err(Error { ErrorKind::InvalidRequest });
            Vec<RouteParameter> parameters;
            for (const auto& parameter : selected.parameters)
                parameters.push({ parameter.name.clone(), parameter.value.clone() });
            bind(request, rstd::move(parameters), selected.path_offset);
            co_return co_await selected.endpoint.call(rstd::move(request));
        }));
    }
    auto into_endpoint() && -> Endpoint {
        return Endpoint::make(
            [router = rstd::move(*this)](Request request) -> rstd::async::coro<ResponseResult> {
                co_return co_await router.call(rstd::move(request));
            });
    }
    auto call(Request request) const -> rstd::async::coro<ResponseResult> {
        auto selected = resolve(request.head(), request.path_offset_);
        if (selected.is_none()) {
            if (fallback_.is_some()) co_return co_await fallback_->call(rstd::move(request));
            Response missing;
            missing.head.status = lihttpto::StatusCode::make(u16(404)).unwrap();
            co_return Ok(rstd::move(missing));
        }
        auto match = rstd::move(selected).unwrap();
        bind(request, rstd::move(match.parameters), match.path_offset);
        co_return co_await match.endpoint.call(rstd::move(request));
    }
};
} // namespace liserveto
