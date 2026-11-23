export module liserveto:static_files;
export import :static_files.file;
export import :endpoint;
#ifdef LITO_FEAT_RESOURCES
export import liresto;
#endif
using namespace rstd::prelude;
using namespace rstd::literals;

struct StaticFilesState;
export namespace liserveto
{
struct SpaFallback {
    String file { String::make("index.html"_str) };
    // Exact decoded paths relative to this mount, without a leading slash.
    Vec<String> routes;
};
struct StaticFilesOptions {
    Option<String>      index { Some(String::make("index.html"_str)) };
    bool                dotfiles {};
    usize               chunk_size { 65536 };
    Option<SpaFallback> spa;
    // File relative to this mount; missing entries retain HTTP 404.
    Option<String> not_found;
};
class StaticFiles {
    rstd::sync::Arc<StaticFilesState> state_;
    explicit StaticFiles(rstd::sync::Arc<StaticFilesState> state);

public:
    StaticFiles(const StaticFiles&) = delete;
    StaticFiles(StaticFiles&&) noexcept;
    auto operator=(StaticFiles&&) noexcept -> StaticFiles&;
    ~StaticFiles();
    // Open the trusted root outside the event loop; request preparation uses blocking workers.
    static auto make(ConfinedDir root, StaticFilesOptions options = {})
        -> rstd::io::Result<StaticFiles>;
#ifdef LITO_FEAT_RESOURCES
    static auto make(liresto::ResourceBundle resources, StaticFilesOptions options = {})
        -> rstd::io::Result<StaticFiles>;
#endif
    auto endpoint() const -> Endpoint;
    // Requires SPA options; register only explicit navigation routes on a Router.
    auto navigation_endpoint() const -> rstd::io::Result<Endpoint>;
};
} // namespace liserveto
