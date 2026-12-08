export module liserveto:incoming;
export import :connection;

using namespace rstd::prelude;
using rstd::sync::Arc;
using rstd::task::Poll;
using rstd::task::Context;
using alloc::boxed::Box;

struct IncomingState {
    rstd::sync::atomic::Atomic<bool> active { true };
    rstd::sync::atomic::Atomic<bool> complete { false };
    rstd::sync::Mutex<liserveto::Body> source;
};
template<class IO>
using ReturnedConnection = rstd::sync::Mutex<Option<Box<liserveto::BasicConnection<IO>>>>;
template<class IO>
struct IncomingFrames {
    using Item       = liserveto::BodyItem;
    using ReadResult = Result<Option<rstd::bytes::Bytes>, liserveto::ConnectionError>;
    Option<Box<liserveto::BasicConnection<IO>>> connection;
    Arc<ReturnedConnection<IO>>                 returned;
    rstd::sync::Weak<IncomingState>             state;
    Option<rstd::async::CoroFuture<ReadResult>> pending;
    bool                                        done {};
    IncomingFrames(Box<liserveto::BasicConnection<IO>> connection,
                   Arc<ReturnedConnection<IO>>         returned,
                   rstd::sync::Weak<IncomingState>     state)
        : connection(Some(rstd::move(connection))),
          returned(rstd::move(returned)),
          state(rstd::move(state)) {}
    IncomingFrames(IncomingFrames&& other) noexcept
        : connection(other.connection.take()),
          returned(rstd::move(other.returned)),
          state(rstd::move(other.state)),
          pending(other.pending.take()),
          done(other.done) {}
    ~IncomingFrames() {
        pending = None();
        if (connection) *returned->lock().unwrap() = connection.take();
    }
    auto                                        requires_input() const -> bool {
        auto owner = state.upgrade();
        return owner && ! owner->complete.load();
    }
    auto poll_next(mut_ref<IncomingFrames> self, Context& cx) -> Poll<Option<Item>> {
        if (self->done) return Poll<Option<Item>>::Ready(None());
        auto owner = self->state.upgrade();
        if (! owner || ! owner->active.load()) {
            self->pending = None();
            self->done    = true;
            return Poll<Option<Item>>::Ready(Some(Item(Err(liserveto::BodyError::Cancelled))));
        }
        if (self->pending.is_none())
            self->pending.insert(rstd::async::into_future((*self->connection)->read_body()));
        auto out = rstd::future::poll(*self->pending, cx);
        if (out.is_pending()) return Poll<Option<Item>>::Pending();
        auto result   = rstd::move(out).take();
        self->pending = None();
        if (result.is_err()) {
            self->done = true;
            auto kind  = result.unwrap_err().kind;
            auto error =
                kind == liserveto::ConnectionErrorKind::Timeout  ? liserveto::BodyError::Timeout
                : kind == liserveto::ConnectionErrorKind::Decode ? liserveto::BodyError::Protocol
                                                                 : liserveto::BodyError::Io;
            return Poll<Option<Item>>::Ready(Some(Item(Err(error))));
        }
        auto bytes = rstd::move(result).unwrap();
        if (bytes.is_some())
            return Poll<Option<Item>>::Ready(
                Some(Item(Ok(lihttpto::BodyFrame::Data(bytes.take().unwrap())))));
        self->done = true;
        owner->complete.store(true);
        auto trailers = (*self->connection)->take_trailers();
        if (trailers.is_some() && ! trailers->is_empty())
            return Poll<Option<Item>>::Ready(
                Some(Item(Ok(lihttpto::BodyFrame::Trailers(trailers.take().unwrap())))));
        return Poll<Option<Item>>::Ready(None());
    }
};

export namespace liserveto
{
class IncomingBody;
template<class IO>
class IncomingConnection {
    friend class IncomingBody;
    Arc<ReturnedConnection<IO>> returned_;
    explicit IncomingConnection(Arc<ReturnedConnection<IO>> returned)
        : returned_(rstd::move(returned)) {}

public:
    // The connection becomes available after the incoming scope expires.
    auto take() -> Option<Box<BasicConnection<IO>>> { return returned_->lock().unwrap()->take(); }
};
class IncomingScope {
    Arc<IncomingState> state_;
    friend class IncomingBody;
    explicit IncomingScope(Arc<IncomingState> state): state_(rstd::move(state)) {}

public:
    IncomingScope(const IncomingScope&)     = delete;
    IncomingScope(IncomingScope&&) noexcept = default;
    ~IncomingScope() { expire(); }
    auto complete() const -> bool { return state_->complete.load(); }
    void expire() {
        if (! state_) return;
        auto source = state_->source.lock().unwrap();
        if (state_->active.exchange(false)) *source = Body {};
    }
};
class IncomingBody {
    Arc<IncomingState> state_;
    bool               done_ {};
    explicit IncomingBody(Arc<IncomingState> state): state_(rstd::move(state)) {}

public:
    using Item                                               = BodyItem;
    IncomingBody(const IncomingBody&)                        = delete;
    IncomingBody(IncomingBody&&) noexcept                    = default;
    auto operator=(IncomingBody&&) noexcept -> IncomingBody& = default;
    template<class IO>
    static auto from_connection(Box<BasicConnection<IO>> connection)
        -> rstd::tuple<IncomingBody, IncomingConnection<IO>> {
        auto state = Arc<IncomingState>::make();
        auto returned = Arc<ReturnedConnection<IO>>::make(None<Box<BasicConnection<IO>>>());
        state->complete.store(connection->body_complete());
        auto source =
            IncomingFrames<IO> { rstd::move(connection), returned.clone(), state.downgrade() };
        *state->source.lock().unwrap() = Body::from_stream(rstd::move(source));
        return rstd::tuple { IncomingBody(rstd::move(state)),
                             IncomingConnection<IO>(rstd::move(returned)) };
    }
    static auto from_body(Body body) -> IncomingBody {
        auto state    = Arc<IncomingState>::make();
        *state->source.lock().unwrap() = rstd::move(body);
        return IncomingBody(rstd::move(state));
    }
    auto scope() const -> IncomingScope { return IncomingScope(state_.clone()); }
    auto requires_input() const -> bool { return ! state_->complete.load(); }
    auto poll_next(mut_ref<IncomingBody> self, Context& cx) -> Poll<Option<Item>> {
        if (self->done_) return Poll<Option<Item>>::Ready(None());
        auto source = self->state_->source.lock().unwrap();
        if (! self->state_->active.load()) {
            self->done_ = true;
            return Poll<Option<Item>>::Ready(Some(Item(Err(BodyError::Cancelled))));
        }
        auto out = rstd::future::poll_next(*source, cx);
        if (out.is_ready()) {
            auto value = rstd::move(out).take();
            if (value.is_none()) {
                self->done_ = true;
                self->state_->complete.store(true);
            } else if (value->is_err())
                self->done_ = true;
            return Poll<Option<Item>>::Ready(rstd::move(value));
        }
        return out;
    }
    auto collect(u64 limit) -> rstd::async::coro<Result<CollectedBody, BodyError>> {
        auto stream = Body::from_stream(rstd::stream::by_ref(*this));
        co_return co_await stream.collect(limit);
    }
};
} // namespace liserveto
