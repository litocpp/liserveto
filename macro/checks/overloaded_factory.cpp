import liserveto;

namespace presets
{
auto save_endpoint(long) -> liserveto::Endpoint;

[[pmacro::attr("liserveto::route", "PUT", "/presets/{preset}")]]
auto save_endpoint(int) -> liserveto::Endpoint;
} // namespace presets
