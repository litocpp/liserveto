export module liserveto.macro;
import std;
import pmacro;

namespace
{
using MacroResult = std::expected<pmacro::TokenStream, pmacro::Error>;

auto ordinary_string(pmacro::TokenTree token) -> bool {
    auto spelling = token.spelling();
    return token.kind() == pmacro::TokenKind::Literal && spelling.size() >= 2 &&
           spelling.front() == '"' && spelling.back() == '"';
}
auto identifier(std::string_view name) -> bool {
    return ! name.empty() && std::ranges::all_of(name, [](char byte) {
        return (byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') ||
               (byte >= '0' && byte <= '9') || byte == '_';
    });
}
} // namespace

[[pmacro::define("liserveto")]]
auto route(pmacro::AttributeInput input, pmacro::Context& context) noexcept -> MacroResult {
    auto bad_argument = [&](std::string_view message, pmacro::Span anchor) -> MacroResult {
        context.diagnostic(pmacro::DiagnosticLevel::Error, anchor, message);
        return std::unexpected(pmacro::Error::InvalidArgument);
    };
    const auto args = input.arguments;
    if (args.size() != 3 || args[1].spelling() != "," || ! ordinary_string(args[0]) ||
        ! ordinary_string(args[2]))
        return bad_argument("liserveto route requires method and pattern string literals",
                            input.attribute_span);

    auto declaration = context.declaration();
    auto function =
        declaration ? std::get_if<pmacro::FunctionInfo>(&(*declaration)->data) : nullptr;
    if (! function || (*declaration)->scope != pmacro::DeclarationScope::Namespace ||
        ! (*declaration)->name || ! identifier(*(*declaration)->name) || function->template_ ||
        function->variadic)
        return bad_argument("liserveto route requires a named namespace-scope Endpoint factory",
                            input.item_span);

    const auto& name = *(*declaration)->name;
    std::string source;
    if ((*declaration)->after_item_export == pmacro::AfterItemExport::Required) source = "export ";
    source += "template<class... Args> auto register_";
    source += name;
    source += "(::liserveto::Router& router, Args&&... args) "
              "-> ::rstd::Result<::rstd::empty, ::liserveto::RouteError> { "
              "using Factory [[maybe_unused]] = decltype(&";
    source += name;
    source += "); auto endpoint = (";
    source += name;
    source += ")(static_cast<Args&&>(args)...); "
              "static_assert(::rstd::mtp::same_as<decltype(endpoint), ::liserveto::Endpoint>, "
              "\"liserveto route factory must return liserveto::Endpoint\"); "
              "auto method = ::lihttpto::Method::parse(::rstd::literals::operator\"\"_str<";
    source += args[0].spelling();
    source +=
        ">()); if (method.is_err()) return ::rstd::Err(::liserveto::RouteError::InvalidMethod); "
        "return router.route(::rstd::move(method).unwrap(), ::rstd::literals::operator\"\"_str<";
    source += args[2].spelling();
    source += ">(), ::rstd::move(endpoint)); }";

    auto output = context.parse(source, input.attribute_span);
    if (! output) return output;
    if (auto emitted = context.emit(pmacro::OutputLocation::AfterItem, *output); ! emitted)
        return std::unexpected(emitted.error());
    return input.item;
}
