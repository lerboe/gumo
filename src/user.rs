use std::fmt::Display;
use std::future::Future;
use std::marker::PhantomData;

/// A virtual user: sends one request at a time, whatever a request is for the benchmarked system.
///
/// Implement this to keep state between the requests of a user, such as its connection, and pass
/// it to [`Bencher::iter_with_users`](crate::Bencher::iter_with_users). For requests that do not
/// need any, there is [`Bencher::iter`](crate::Bencher::iter).
///
/// gumo waits for every request to finish, so implementations should limit how long one can take.
pub trait User: Send + 'static {
    type Request: Send + 'static;
    /// Failed requests are counted by the text of their error.
    type Error: Display + Send;

    /// Prepares for the next request, e.g. by connecting if there is no open connection. This is
    /// not part of the measured duration.
    ///
    /// It is called before every request, and additionally once before the benchmark starts,
    /// which is aborted if that fails.
    fn ready(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async { Ok(()) }
    }

    /// Sends a request and waits for the response. How long this takes is what gumo measures.
    fn send(
        &mut self,
        request: Self::Request,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// A user without state, whose requests are futures.
pub(crate) struct Stateless<F>(PhantomData<fn(F)>);

impl<F> Stateless<F> {
    pub(crate) fn new() -> Self {
        Stateless(PhantomData)
    }
}

impl<F, T, E> User for Stateless<F>
where
    F: Future<Output = Result<T, E>> + Send + 'static,
    E: Display + Send + 'static,
{
    type Request = F;
    type Error = E;

    async fn send(&mut self, request: F) -> Result<(), E> {
        request.await.map(drop)
    }
}
