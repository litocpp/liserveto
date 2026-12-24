export module liserveto:router;
export import :endpoint;

using namespace rstd::prelude;
using namespace rstd::literals;
using lihttpto::KnownMethod;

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
struct MethodRoute {
    lihttpto::Method    method;
    liserveto::Endpoint endpoint;
};

export namespace liserveto
{
enum class RouteError
{
    InvalidPattern,
    InvalidMethod,
    Duplicate,
    ParameterConflict,
    FallbackConflict,
    IncompatibleOptions
};

enum class RoutePath
{
    Decoded,
    Escaped
};

struct RouterOptions {
    RoutePath path              = RoutePath::Decoded;
    bool      head_for_get      = true;
    bool      automatic_options = false;

    auto operator==(const RouterOptions&) const -> bool = default;
};
class MethodRouter {
    friend class Router;

    Vec<MethodRoute>   methods_;
    Option<Endpoint>   fallback_;
    Option<RouteError> error_;

    auto find(const lihttpto::Method& method) const noexcept(! rstd::panic_::can_unwind)
        -> Option<const Endpoint&> {
        for (const auto& route : methods_)
            if (route.method == method) return Some<const Endpoint&>(route.endpoint);
        return None();
    }
    auto merge_error(const MethodRouter& other) const noexcept(! rstd::panic_::can_unwind)
        -> Option<RouteError> {
        for (const auto& route : other.methods_)
            if (find(route.method)) return Some(RouteError::Duplicate);
        if (fallback_ && other.fallback_) return Some(RouteError::FallbackConflict);
        return None();
    }
    void append(MethodRouter other) noexcept(! rstd::panic_::can_unwind) {
        for (auto& route : other.methods_) methods_.push(rstd::move(route));
        if (other.fallback_) fallback_ = other.fallback_.take();
    }
    auto allowed(const RouterOptions& options) const noexcept(! rstd::panic_::can_unwind)
        -> String {
        Vec<ref<str>> methods;
        auto          add = [&](ref<str> method) noexcept(! rstd::panic_::can_unwind) {
            for (const auto& current : methods)
                if (current == method) return;
            methods.push(rstd::move(method));
        };
        const lihttpto::Method head(KnownMethod::Head);
        const lihttpto::Method options_method(KnownMethod::Options);
        for (const auto& route : methods_) {
            add(route.method.as_ref());
            if (options.head_for_get && route.method == KnownMethod::Get) add(head.as_ref());
        }
        if (options.automatic_options) add(options_method.as_ref());

        String allow;
        for (const auto& method : methods) {
            if (! allow.is_empty()) allow.push_str(", "_str);
            allow.push_str(method);
        }
        return allow;
    }

public:
    auto on(lihttpto::Method method, Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind)
        -> MethodRouter {
        if (! error_) {
            if (find(method))
                error_.insert(RouteError::Duplicate);
            else
                methods_.push({ rstd::move(method), rstd::move(endpoint) });
        }
        return rstd::move(*this);
    }
    auto get(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Get), rstd::move(endpoint));
    }
    auto head(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Head), rstd::move(endpoint));
    }
    auto post(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Post), rstd::move(endpoint));
    }
    auto put(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Put), rstd::move(endpoint));
    }
    auto patch(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Patch), rstd::move(endpoint));
    }
    auto delete_(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Delete), rstd::move(endpoint));
    }
    auto options(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        return rstd::move(*this).on(lihttpto::Method(KnownMethod::Options), rstd::move(endpoint));
    }
    auto fallback(Endpoint endpoint) && noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
        fallback_.insert(rstd::move(endpoint));
        return rstd::move(*this);
    }
};

auto get(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.get(rstd::move(endpoint));
}
auto head(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.head(rstd::move(endpoint));
}
auto post(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.post(rstd::move(endpoint));
}
auto put(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.put(rstd::move(endpoint));
}
auto patch(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.patch(rstd::move(endpoint));
}
auto options(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.options(rstd::move(endpoint));
}
auto delete_(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) -> MethodRouter {
    return MethodRouter {}.delete_(rstd::move(endpoint));
}
auto on(lihttpto::Method method, Endpoint endpoint) noexcept(! rstd::panic_::can_unwind)
    -> MethodRouter {
    return MethodRouter {}.on(rstd::move(method), rstd::move(endpoint));
}
} // namespace liserveto

auto parse_route_pattern(ref<str> pattern) noexcept(! rstd::panic_::can_unwind)
    -> Result<Vec<RoutePart>, liserveto::RouteError> {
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

struct RegisteredRoute {
    Vec<RoutePart>              parts;
    liserveto::MethodRouter     methods;
    Option<liserveto::Endpoint> mounted;
    String                      allow;
};

auto route_matches(const RegisteredRoute& route, const RouteSegments& path) -> bool {
    usize index {};
    for (const auto& part : route.parts) {
        if (index == path.size()) return false;
        if (part.kind == RoutePartKind::CatchAll)
            return index + usize(1) < path.size() || ! path.segment(index).is_empty();
        if (part.kind == RoutePartKind::Parameter && path.segment(index).is_empty()) return false;
        if (part.kind == RoutePartKind::Literal &&
            part.value.as_str().as_bytes() != path.segment(index))
            return false;
        ++index;
    }
    return route.mounted.is_some() || index == path.size();
}
auto route_precedence(const RegisteredRoute& left, const RegisteredRoute& right) -> int {
    auto length = rstd::cmp::max(left.parts.len(), right.parts.len()) + usize(1);
    auto rank   = [](const RegisteredRoute& route, usize index) {
        if (index >= route.parts.len()) return route.mounted.is_some() ? 0 : 4;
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

auto matching_shape(const RegisteredRoute& left,
                    const RegisteredRoute& right) noexcept(! rstd::panic_::can_unwind) -> bool {
    if (left.parts.len() != right.parts.len() || left.mounted.is_some() != right.mounted.is_some())
        return false;
    for (usize i {}; i < left.parts.len(); ++i) {
        const auto& a = left.parts[i];
        const auto& b = right.parts[i];
        if (a.kind != b.kind || (a.kind == RoutePartKind::Literal && a.value != b.value))
            return false;
    }
    return true;
}

auto route_parameters(const RegisteredRoute& route, const RouteSegments& path)
    -> Vec<liserveto::RouteParameter> {
    Vec<liserveto::RouteParameter> parameters;
    usize                          index {};
    for (const auto& part : route.parts) {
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
    return parameters;
}

export namespace liserveto
{
class Router {
    struct Match {
        usize               index;
        Vec<RouteParameter> parameters;
    };

    Vec<RegisteredRoute> routes_;
    Option<Endpoint>     fallback_;
    RouterOptions        options_;

    auto destination(const RegisteredRoute& route) const noexcept(! rstd::panic_::can_unwind)
        -> Result<Option<usize>, RouteError> {
        for (usize index {}; index < routes_.len(); ++index) {
            const auto& existing = routes_[index];
            if (! matching_shape(existing, route)) continue;
            for (usize i {}; i < existing.parts.len(); ++i)
                if (existing.parts[i].value != route.parts[i].value)
                    return Err(RouteError::ParameterConflict);
            if (route.mounted) return Err(RouteError::Duplicate);
            if (auto error = existing.methods.merge_error(route.methods); error) return Err(*error);
            return Ok(Some(index));
        }
        return Ok(None<usize>());
    }
    void add(RegisteredRoute route,
             Option<usize>   destination) noexcept(! rstd::panic_::can_unwind) {
        if (destination) {
            auto& existing = routes_[*destination];
            existing.methods.append(rstd::move(route.methods));
            existing.allow = existing.methods.allowed(options_);
        } else {
            routes_.push(rstd::move(route));
        }
    }
    auto insert(ref<str>         pattern,
                MethodRouter     methods,
                Option<Endpoint> service) noexcept(! rstd::panic_::can_unwind)
        -> Result<empty, RouteError> {
        if (methods.error_) return Err(*methods.error_);
        auto parsed = parse_route_pattern(pattern);
        if (parsed.is_err()) return Err(parsed.unwrap_err());
        auto parts = rstd::move(parsed).unwrap();
        if (service)
            for (const auto& part : parts)
                if (part.kind != RoutePartKind::Literal) return Err(RouteError::InvalidPattern);
        auto route = RegisteredRoute {
            rstd::move(parts), rstd::move(methods), rstd::move(service), String {}
        };
        auto position = destination(route);
        if (position.is_err()) return Err(position.unwrap_err());
        if (! route.mounted && position->is_none()) route.allow = route.methods.allowed(options_);
        add(rstd::move(route), rstd::move(position).unwrap());
        return Ok(empty {});
    }
    auto resolve(const lihttpto::RequestHead& head, usize offset) const -> Option<Match> {
        const auto& target = head.line.resource;
        if (target.form != lihttpto::TargetForm::Origin &&
            target.form != lihttpto::TargetForm::Absolute)
            return None();
        RouteSegments path(target, offset, options_.path);
        Option<usize> index;
        for (usize current {}; current < routes_.len(); ++current) {
            const auto& route = routes_[current];
            if (route_matches(route, path) &&
                (! index || route_precedence(route, routes_[*index]) > 0))
                index.insert(current);
        }
        if (! index) return None();
        return Some(Match { *index, route_parameters(routes_[*index], path) });
    }

public:
    Router() = default;
    explicit Router(RouterOptions options): options_(options) {}

    // Finish registration before sharing the router between concurrent calls.
    auto route(ref<str> pattern, MethodRouter methods) noexcept(! rstd::panic_::can_unwind)
        -> Result<empty, RouteError> {
        return insert(pattern, rstd::move(methods), None());
    }
    auto route(lihttpto::Method method,
               ref<str>         pattern,
               Endpoint         endpoint) noexcept(! rstd::panic_::can_unwind)
        -> Result<empty, RouteError> {
        return route(pattern, on(rstd::move(method), rstd::move(endpoint)));
    }
    auto get(ref<str> pattern, Endpoint endpoint) noexcept(! rstd::panic_::can_unwind)
        -> Result<empty, RouteError> {
        return route(pattern, liserveto::get(rstd::move(endpoint)));
    }
    auto post(ref<str> pattern, Endpoint endpoint) noexcept(! rstd::panic_::can_unwind)
        -> Result<empty, RouteError> {
        return route(pattern, liserveto::post(rstd::move(endpoint)));
    }
    auto mount(ref<str> pattern, Endpoint endpoint) noexcept(! rstd::panic_::can_unwind)
        -> Result<empty, RouteError> {
        return insert(pattern, MethodRouter {}, Some(rstd::move(endpoint)));
    }
    auto nest(ref<str> pattern, Router router) -> Result<empty, RouteError> {
        return mount(pattern, rstd::move(router).into_endpoint());
    }
    auto merge(Router other) noexcept(! rstd::panic_::can_unwind) -> Result<empty, RouteError> {
        if (options_ != other.options_) return Err(RouteError::IncompatibleOptions);
        if (fallback_ && other.fallback_) return Err(RouteError::FallbackConflict);

        Vec<Option<usize>> destinations;
        for (const auto& route : other.routes_) {
            auto position = destination(route);
            if (position.is_err()) return Err(position.unwrap_err());
            destinations.push(rstd::move(position).unwrap());
        }
        for (usize i {}; i < other.routes_.len(); ++i)
            add(rstd::move(other.routes_[i]), destinations[i]);
        if (other.fallback_) fallback_ = other.fallback_.take();
        return Ok(empty {});
    }
    void fallback(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) {
        fallback_ = Some(rstd::move(endpoint));
    }
    void method_not_allowed_fallback(Endpoint endpoint) noexcept(! rstd::panic_::can_unwind) {
        for (auto& route : routes_)
            if (! route.mounted && ! route.methods.fallback_)
                route.methods.fallback_.insert(endpoint.clone());
    }
    auto into_endpoint() && -> Endpoint {
        return Endpoint::make(
            [router = rstd::move(*this)](Request request) -> rstd::async::coro<ResponseResult> {
                co_return co_await router.call(rstd::move(request));
            });
    }
    auto call(Request request) const -> rstd::async::coro<ResponseResult> {
        auto matched = resolve(request.head(), request.path_offset_);
        if (! matched) {
            if (fallback_) co_return co_await fallback_->call(rstd::move(request));
            Response missing;
            missing.head.status = lihttpto::StatusCode::make(u16(404)).unwrap();
            co_return Ok(rstd::move(missing));
        }

        const auto& route = routes_[matched->index];
        if (route.mounted) {
            request.path_offset_ += route.parts.len();
            co_return co_await route.mounted->call(rstd::move(request));
        }

        const auto& method   = request.head().line.method;
        auto        endpoint = route.methods.find(method);
        if (! endpoint && options_.head_for_get && method == KnownMethod::Head)
            endpoint = route.methods.find(lihttpto::Method(KnownMethod::Get));
        const bool automatic_options = options_.automatic_options && method == KnownMethod::Options;
        if (! endpoint && ! automatic_options) endpoint = route.methods.fallback_.as_ref();
        if (endpoint) {
            for (auto& parameter : matched->parameters)
                request.parameters_.push(rstd::move(parameter));
            co_return co_await endpoint->call(rstd::move(request));
        }

        Response response;
        response.head.status =
            lihttpto::StatusCode::make(automatic_options ? u16(204) : u16(405)).unwrap();
        response.head.headers.add("Allow"_str, route.allow.as_str()).unwrap();
        co_return Ok(rstd::move(response));
    }
};
} // namespace liserveto
