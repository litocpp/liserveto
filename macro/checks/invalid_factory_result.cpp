import liserveto;

[[pmacro::attr("liserveto::route", "GET", "/invalid")]]
auto invalid() -> int {
    return 0;
}

void register_invalid_factory(liserveto::Router& router) {
    (void)register_invalid(router);
}
