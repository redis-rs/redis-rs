use std::{
    collections::HashSet,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{self, Poll},
    time::Duration,
};

use crate::errors::{RetryMethod, ServerError};
use crate::{
    Cmd, RedisResult,
    cluster_async::OperationTarget,
    cluster_handling::NodeAddress,
    cluster_handling::client::RetryParams,
    cluster_handling::redirect_address,
    cluster_routing::{Redirect, Slot},
};

use futures_util::{future::BoxFuture, ready};
use log::{trace, warn};
use pin_project_lite::pin_project;
use tokio::sync::oneshot;

use super::{
    OperationResult, PollFlushAction, Response,
    routing::{InternalRoutingInfo, InternalSingleNodeRouting},
};

#[derive(Clone)]
pub(super) enum CmdArg<C> {
    Cmd {
        cmd: Arc<Cmd>,
        routing: InternalRoutingInfo<C>,
    },
    Pipeline {
        pipeline: Arc<crate::Pipeline>,
        offset: usize,
        count: usize,
        route: InternalSingleNodeRouting<C>,
    },
    Reconnect(NodeAddress),
}

pub(super) enum Retry<C> {
    Immediately {
        request: PendingRequest<C>,
    },
    MoveToPending {
        request: PendingRequest<C>,
    },
    AfterSleep {
        request: PendingRequest<C>,
        sleep_duration: Duration,
    },
}

impl<C> CmdArg<C> {
    fn set_redirect(&mut self, redirect: Option<Redirect>) {
        if let Some(redirect) = redirect {
            match self {
                Self::Reconnect(_) => {}
                Self::Cmd { routing, .. } => match routing {
                    InternalRoutingInfo::SingleNode(route) => {
                        let redirect = InternalSingleNodeRouting::Redirect {
                            redirect,
                            previous_routing: Box::new(std::mem::take(route)),
                        }
                        .into();
                        *routing = redirect;
                    }
                    InternalRoutingInfo::MultiNode(_) => {
                        // Cannot redirect a multi-node request, so just ignore the redirect.
                        warn!("Received a redirect for a multi-node request, ignoring it");
                    }
                },
                Self::Pipeline { route, .. } => {
                    let redirect = InternalSingleNodeRouting::Redirect {
                        redirect,
                        previous_routing: Box::new(std::mem::take(route)),
                    };
                    *route = redirect;
                }
            }
        }
    }

    fn reset_routing(&mut self) {
        let fix_route = |route: &mut InternalSingleNodeRouting<C>| {
            while let InternalSingleNodeRouting::Redirect {
                previous_routing, ..
            } = route
            {
                *route = std::mem::take(previous_routing.as_mut());
            }

            if let InternalSingleNodeRouting::Connection { identifier, .. } = route {
                *route = InternalSingleNodeRouting::ByAddress(std::mem::take(identifier));
            }
        };
        match self {
            Self::Reconnect(_) => {}
            Self::Cmd { routing, .. } => {
                if let InternalRoutingInfo::SingleNode(route) = routing {
                    fix_route(route);
                }
            }
            Self::Pipeline { route, .. } => {
                fix_route(route);
            }
        }
    }
}

pin_project! {
    #[project = RequestStateProj]
    pub(super) enum RequestState<F> {
        Future {
            #[pin]
            future: F,
        },
        Sleep {
            #[pin]
            sleep: BoxFuture<'static, ()>,
        },
    }
}

// A wrapper that defines the expectation regarding the result of a request.
pub(super) enum ResultExpectation {
    // request was received from the user, and so must continue as long as the sender is alive
    External(oneshot::Sender<RedisResult<Response>>),
    // request was created internally, and must continue regardless of the response.
    Internal,
}

impl ResultExpectation {
    pub(super) fn send(self, result: RedisResult<Response>) {
        let _ = match self {
            Self::External(sender) => sender.send(result),
            Self::Internal => Ok(()),
        };
    }

    pub(super) fn is_closed(&self) -> bool {
        match self {
            Self::External(sender) => sender.is_closed(),
            Self::Internal => false,
        }
    }
}

pub(super) struct PendingRequest<C> {
    pub(super) retry: u32,
    pub(super) sender: ResultExpectation,
    pub(super) cmd: CmdArg<C>,
}

pin_project! {
    pub(super) struct Request<C> {
        pub(super) retry_params: RetryParams,
        pub(super) request: Option<PendingRequest<C>>,
        #[pin]
        pub(super) future: RequestState<BoxFuture<'static, OperationResult>>,
    }
}

pub(crate) fn choose_response<C>(
    result: OperationResult,
    mut request: PendingRequest<C>,
    retry_params: &RetryParams,
) -> (Option<Retry<C>>, PollFlushAction) {
    // Reconnect requests are internal signals - just trigger reconnect, no retry.
    if let CmdArg::Reconnect(addr) = &request.cmd {
        let addr = addr.clone();
        request.sender.send(Ok(Response::Single(crate::Value::Nil)));
        return (
            None,
            PollFlushAction::Reconnect(std::collections::HashSet::from([addr])),
        );
    }

    let (target, epoch, result) = result;
    let err = match result {
        Ok(item) => {
            if let Some(error) = match &item {
                Response::Single(value) if value.is_error_that_requires_action() => {
                    Some(value.clone().extract_error().unwrap_err())
                }
                Response::Multiple(values) => values
                    .iter()
                    .position(|value| value.is_error_that_requires_action())
                    .map(|position| values[position].clone().extract_error().unwrap_err()),
                _ => None,
            } {
                error
            } else {
                trace!("Ok");
                request.sender.send(Ok(item));
                return (None, PollFlushAction::None);
            }
        }
        Err(err) => err,
    };

    // A transaction aborted while queuing ran nothing. Use its actionable error
    // for recovery, and keep the original EXECABORT for the caller.
    let actionable_in_transaction = err.actionable_error_in_aborted_transaction();
    let retry_method =
        actionable_in_transaction.map_or_else(|| err.retry_method(), ServerError::retry_method);
    let redirect_node =
        actionable_in_transaction.map_or_else(|| err.redirect_node(), ServerError::redirect_node);
    let redirect_target = redirect_node.and_then(|(node, slot)| {
        let OperationTarget::Node { address } = &target else {
            return None;
        };
        if retry_params.redirects_only {
            Slot::new(slot)?;
        }
        redirect_address(node, address)
    });
    let can_retry = request.retry < retry_params.number_of_retries
        && (!retry_params.redirects_only
            || (redirect_target.is_some()
                && matches!(
                    &request.cmd,
                    CmdArg::Cmd {
                        routing: InternalRoutingInfo::SingleNode(_),
                        ..
                    }
                )));

    macro_rules! retry_or_send {
        ($retry_func: expr) => {
            if can_retry {
                Some($retry_func(request))
            } else {
                let _ = request.sender.send(Err(err));
                None
            }
        };
    }

    request.retry = request.retry.saturating_add(1);

    match (target, retry_method) {
        (OperationTarget::UnknownUserRequestedAddress, _) => {
            request.sender.send(Err(err));
            (None, PollFlushAction::None)
        }
        (_, RetryMethod::ReconnectFromInitialConnections) => {
            let retry = retry_or_send!(|mut request: PendingRequest<C>| {
                request.cmd.reset_routing();
                Retry::MoveToPending { request }
            });
            (retry, PollFlushAction::ReconnectFromInitialConnections)
        }

        (OperationTarget::Node { address }, RetryMethod::Reconnect) => (
            retry_or_send!(|mut request: PendingRequest<C>| {
                request.cmd.reset_routing();
                Retry::MoveToPending { request }
            }),
            PollFlushAction::Reconnect(HashSet::from([address])),
        ),

        (OperationTarget::FanOut, _) => {
            // Fanout operation are retried per internal request, and don't need additional retries.
            request.sender.send(Err(err));
            (None, PollFlushAction::None)
        }
        (OperationTarget::NotFound, _) => {
            let retry = retry_or_send!(|mut request: PendingRequest<C>| {
                request.cmd.reset_routing();
                Retry::AfterSleep {
                    sleep_duration: retry_params.wait_time_for_retry(request.retry),
                    request,
                }
            });
            (retry, PollFlushAction::RebuildSlots { from_epoch: epoch })
        }

        (
            OperationTarget::Node { .. },
            method @ (RetryMethod::AskRedirect | RetryMethod::MovedRedirect),
        ) => {
            let (redirect, action) = if matches!(method, RetryMethod::MovedRedirect) {
                (
                    redirect_target.map(Redirect::Moved),
                    PollFlushAction::RebuildSlots { from_epoch: epoch },
                )
            } else {
                (redirect_target.map(Redirect::Ask), PollFlushAction::None)
            };
            let retry = retry_or_send!(|mut request: PendingRequest<C>| {
                request.cmd.set_redirect(redirect);
                Retry::Immediately { request }
            });
            (retry, action)
        }

        (_, RetryMethod::RefreshSlotsAndRetry) => {
            let retry = retry_or_send!(|mut request: PendingRequest<C>| {
                // No redirect address is available (e.g. READONLY), so re-route by slot
                // against the refreshed topology.
                request.cmd.reset_routing();
                Retry::MoveToPending { request }
            });
            (retry, PollFlushAction::RebuildSlots { from_epoch: epoch })
        }

        (_, RetryMethod::WaitAndRetry) => (
            retry_or_send!(|request: PendingRequest<C>| {
                Retry::AfterSleep {
                    sleep_duration: retry_params.wait_time_for_retry(request.retry),
                    request,
                }
            }),
            PollFlushAction::None,
        ),

        (_, RetryMethod::NoRetry) => {
            request.sender.send(Err(err));
            (None, PollFlushAction::None)
        }

        (_, RetryMethod::RetryImmediately) => (
            retry_or_send!(|request: PendingRequest<C>| { Retry::MoveToPending { request } }),
            PollFlushAction::None,
        ),
    }
}

impl<C> Future for Request<C> {
    type Output = (Option<Retry<C>>, PollFlushAction);

    fn poll(mut self: Pin<&mut Self>, cx: &mut task::Context) -> Poll<Self::Output> {
        let mut this = self.as_mut().project();
        if this.request.is_none() || this.request.as_ref().unwrap().sender.is_closed() {
            return Poll::Ready((None, PollFlushAction::None));
        }

        let future = match this.future.as_mut().project() {
            RequestStateProj::Future { future } => future,
            RequestStateProj::Sleep { sleep } => {
                ready!(sleep.poll(cx));
                return (
                    Some(Retry::Immediately {
                        // can unwrap, because we tested for `is_none`` earlier in the function
                        request: this.request.take().unwrap(),
                    }),
                    PollFlushAction::None,
                )
                    .into();
            }
        };
        let result = ready!(future.poll(cx));

        // can unwrap, because we tested for `is_none`` earlier in the function
        let request = this.request.take().unwrap();
        Poll::Ready(choose_response(result, request, this.retry_params))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::sync::Arc;

    use tokio::sync::oneshot;

    use crate::{
        RedisError, RedisResult, Value,
        cluster_async::{PollFlushAction, routing},
        cluster_handling::NodeAddress,
        cluster_handling::client::RetryParams,
        parse_redis_value,
    };

    use super::*;

    fn get_redirect<C>(request: &PendingRequest<C>) -> Option<Redirect> {
        match &request.cmd {
            CmdArg::Cmd { routing, .. } => match routing {
                InternalRoutingInfo::SingleNode(InternalSingleNodeRouting::Redirect {
                    redirect,
                    ..
                }) => Some(redirect.clone()),
                _ => None,
            },
            CmdArg::Pipeline { route, .. } => match route {
                InternalSingleNodeRouting::Redirect { redirect, .. } => Some(redirect.clone()),
                _ => None,
            },
            CmdArg::Reconnect(_) => None,
        }
    }

    fn request_and_receiver(
        retry: u32,
    ) -> (
        PendingRequest<usize>,
        oneshot::Receiver<RedisResult<Response>>,
    ) {
        let (sender, receiver) = oneshot::channel();
        (
            PendingRequest::<usize> {
                retry,
                sender: ResultExpectation::External(sender),
                cmd: super::CmdArg::Cmd {
                    cmd: Arc::new(crate::cmd("foo")),
                    routing: routing::InternalSingleNodeRouting::Random.into(),
                },
            },
            receiver,
        )
    }

    const ADDRESS: NodeAddress = NodeAddress::from_parts(arcstr::literal!("foo"), 1234);

    fn single_result(val: &str) -> RedisResult<Response> {
        parse_redis_value(val.as_bytes()).map(Response::Single)
    }

    fn to_err(error: &str) -> RedisError {
        crate::parse_redis_value(error.as_bytes())
            .unwrap()
            .extract_error()
            .unwrap_err()
    }

    #[rstest::rstest]
    fn should_redirect_and_retry_on_ask_error_if_retries_remain(
        #[values(false, true)] redirects_only: bool,
    ) {
        let (request, mut receiver) = request_and_receiver(0);
        let err_string = format!("-ASK 123 {ADDRESS}\r\n");
        let err = || single_result(&err_string);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, err());
        let mut retry_params = RetryParams::default();
        retry_params.redirects_only = redirects_only;
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_matches!(receiver.try_recv(), Err(_));
        if let Some(super::Retry::Immediately { request, .. }) = retry {
            assert_eq!(get_redirect(&request), Some(Redirect::Ask(ADDRESS)));
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::None);

        // try the same, without remaining retries
        let (request, mut receiver) = request_and_receiver(retry_params.number_of_retries);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, err());
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_eq!(receiver.try_recv(), Ok(Err(to_err(&err_string))));
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::None);
    }

    #[rstest::rstest]
    fn should_retry_and_refresh_slots_on_move_error_if_retries_remain(
        #[values(false, true)] redirects_only: bool,
    ) {
        let err_string = format!("-MOVED 123 {ADDRESS}\r\n");
        let err = || single_result(&err_string);
        let (request, mut receiver) = request_and_receiver(0);
        let result = (OperationTarget::Node { address: ADDRESS }, 7, err());
        let mut retry_params = RetryParams::default();
        retry_params.redirects_only = redirects_only;
        let (retry, next) = choose_response(result, request, &retry_params);

        if let Some(super::Retry::Immediately { request, .. }) = retry {
            assert_eq!(get_redirect(&request), Some(Redirect::Moved(ADDRESS)));
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 7 });
        assert_matches!(receiver.try_recv(), Err(_));

        // try the same, without remaining retries
        let (request, mut receiver) = request_and_receiver(retry_params.number_of_retries);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, err());
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_eq!(receiver.try_recv(), Ok(Err(to_err(&err_string))));
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 0 });
    }

    #[test]
    fn should_refresh_slots_and_retry_on_readonly_error_if_retries_remain() {
        let err_string = "-READONLY You can't write against a read only replica.\r\n";
        let err = || single_result(err_string);
        let (request, mut receiver) = request_and_receiver(0);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, err());
        let retry_params = RetryParams::default();
        let (retry, next) = choose_response(result, request, &retry_params);

        // READONLY has no redirect address, so the request keeps its (slot-based) routing
        // and is retried after a sleep once the slot map has been rebuilt.
        if let Some(super::Retry::MoveToPending { request }) = retry {
            assert!(get_redirect(&request).is_none());
        } else {
            panic!("Expected a move-to-pending");
        }
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 0 });
        assert_matches!(receiver.try_recv(), Err(_));

        // Once retries are exhausted, the error is surfaced (still rebuilding slots).
        let (request, mut receiver) = request_and_receiver(retry_params.number_of_retries);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, err());
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_eq!(receiver.try_recv(), Ok(Err(to_err(err_string))));
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 0 });
    }

    fn aborted_transaction(replies: &[String]) -> RedisError {
        RedisError::make_aborted_transaction(
            replies
                .iter()
                .enumerate()
                .map(|(index, reply)| {
                    let Value::ServerError(err) = parse_redis_value(reply.as_bytes()).unwrap()
                    else {
                        unreachable!("not an error reply");
                    };
                    (index, err)
                })
                .collect(),
        )
    }

    fn assert_is_aborted_transaction(
        received: Result<RedisResult<Response>, oneshot::error::TryRecvError>,
        replies: &[String],
    ) {
        let err = received.unwrap().unwrap_err();
        assert_eq!(
            err.kind(),
            crate::ErrorKind::Server(crate::ServerErrorKind::ExecAbort)
        );
        let errs = err.into_server_errors().unwrap();
        let expected = aborted_transaction(replies).into_server_errors().unwrap();
        assert_eq!(errs, expected);
    }

    #[rstest::rstest]
    fn redirects_only_does_not_replay_a_pipeline_after_moved(#[values(false, true)] atomic: bool) {
        let reply = format!("-MOVED 123 {ADDRESS}\r\n");
        let mut retry_params = RetryParams::default();
        retry_params.redirects_only = true;
        let (mut request, mut receiver) = request_and_receiver(0);
        let mut pipeline = crate::pipe();
        pipeline.cmd("INCR").arg("counter");
        let response = if atomic {
            pipeline.atomic();
            Err(aborted_transaction(std::slice::from_ref(&reply)))
        } else {
            Ok(Response::Multiple(vec![
                parse_redis_value(reply.as_bytes()).unwrap(),
            ]))
        };
        request.cmd = CmdArg::Pipeline {
            pipeline: Arc::new(pipeline),
            offset: if atomic { 2 } else { 0 },
            count: 1,
            route: InternalSingleNodeRouting::Random,
        };
        let (retry, action) = choose_response(
            (OperationTarget::Node { address: ADDRESS }, 3, response),
            request,
            &retry_params,
        );

        assert!(retry.is_none());
        assert_eq!(action, PollFlushAction::RebuildSlots { from_epoch: 3 });
        if atomic {
            assert_is_aborted_transaction(receiver.try_recv(), &[reply]);
        } else {
            assert_eq!(receiver.try_recv(), Ok(Err(to_err(&reply))));
        }
    }

    #[rstest::rstest]
    #[case::missing_address("-ASK 123\r\n", 1, PollFlushAction::None)]
    #[case::invalid_slot("-MOVED 16384 foo:1234\r\n", 1, PollFlushAction::RebuildSlots { from_epoch: 3 })]
    #[case::zero_budget("-MOVED 123 foo:1234\r\n", 0, PollFlushAction::RebuildSlots { from_epoch: 3 })]
    fn redirects_only_rejects_unusable_redirects_or_zero_budget(
        #[case] reply: &str,
        #[case] budget: u32,
        #[case] action: PollFlushAction,
    ) {
        let mut retry_params = RetryParams::default();
        retry_params.redirects_only = true;
        retry_params.number_of_retries = budget;
        let (request, mut receiver) = request_and_receiver(0);
        let result = (
            OperationTarget::Node { address: ADDRESS },
            3,
            single_result(reply),
        );

        let (retry, next) = choose_response(result, request, &retry_params);

        assert!(retry.is_none());
        assert_eq!(next, action);
        assert_eq!(receiver.try_recv(), Ok(Err(to_err(reply))));
    }

    #[test]
    fn redirects_only_preserves_recovery_without_replay() {
        use std::io;

        let mut retry_params = RetryParams::default();
        retry_params.redirects_only = true;
        let node = || OperationTarget::Node { address: ADDRESS };
        let disconnect = || io::Error::from(io::ErrorKind::BrokenPipe).into();
        for (target, error, action) in [
            (
                node(),
                io::Error::from(io::ErrorKind::TimedOut).into(),
                PollFlushAction::None,
            ),
            (
                node(),
                disconnect(),
                PollFlushAction::Reconnect(HashSet::from([ADDRESS])),
            ),
            (
                OperationTarget::NotFound,
                disconnect(),
                PollFlushAction::RebuildSlots { from_epoch: 3 },
            ),
            (
                OperationTarget::FanOut,
                (crate::ErrorKind::ClusterConnectionNotFound, "").into(),
                PollFlushAction::ReconnectFromInitialConnections,
            ),
            (
                node(),
                to_err("-READONLY old primary\r\n"),
                PollFlushAction::RebuildSlots { from_epoch: 3 },
            ),
            (
                node(),
                to_err("-TRYAGAIN mock error\r\n"),
                PollFlushAction::None,
            ),
        ] {
            let (request, mut receiver) = request_and_receiver(0);
            let result = (target, 3, Err(error.clone()));

            let (retry, next) = choose_response(result, request, &retry_params);

            assert!(retry.is_none(), "{error}");
            assert_eq!(next, action);
            let received = receiver.try_recv().unwrap().unwrap_err();
            assert_eq!(received.kind(), error.kind());
            assert_eq!(received.to_string(), error.to_string());
        }
    }

    #[test]
    fn should_retry_and_refresh_slots_on_aborted_transaction_with_move_error() {
        let replies = [
            format!("-MOVED 123 {ADDRESS}\r\n"),
            format!("-MOVED 123 {ADDRESS}\r\n"),
        ];
        let retry_params = RetryParams::default();

        let (request, mut receiver) = request_and_receiver(0);
        let result = (
            OperationTarget::Node { address: ADDRESS },
            0,
            Err(aborted_transaction(&replies)),
        );
        let (retry, next) = choose_response(result, request, &retry_params);

        if let Some(super::Retry::Immediately { request, .. }) = retry {
            assert_eq!(get_redirect(&request), Some(Redirect::Moved(ADDRESS)));
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 0 });
        assert_matches!(receiver.try_recv(), Err(_));

        // Once retries are exhausted, the original aborted transaction error is surfaced.
        let (request, mut receiver) = request_and_receiver(retry_params.number_of_retries);
        let result = (
            OperationTarget::Node { address: ADDRESS },
            0,
            Err(aborted_transaction(&replies)),
        );
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_is_aborted_transaction(receiver.try_recv(), &replies);
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 0 });
    }

    #[test]
    fn should_redirect_and_retry_on_aborted_transaction_with_ask_error() {
        let replies = [
            "-ERR wrong number of arguments\r\n".to_string(),
            format!("-ASK 123 {ADDRESS}\r\n"),
        ];
        let retry_params = RetryParams::default();

        let (request, mut receiver) = request_and_receiver(0);
        let result = (
            OperationTarget::Node { address: ADDRESS },
            0,
            Err(aborted_transaction(&replies)),
        );
        let (retry, next) = choose_response(result, request, &retry_params);

        if let Some(super::Retry::Immediately { request, .. }) = retry {
            assert_eq!(get_redirect(&request), Some(Redirect::Ask(ADDRESS)));
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::None);
        assert_matches!(receiver.try_recv(), Err(_));
    }

    #[test]
    fn should_not_retry_aborted_transaction_without_actionable_error() {
        let replies = ["-ERR wrong number of arguments\r\n".to_string()];
        let (request, mut receiver) = request_and_receiver(0);
        let result = (
            OperationTarget::Node { address: ADDRESS },
            0,
            Err(aborted_transaction(&replies)),
        );
        let (retry, next) = choose_response(result, request, &RetryParams::default());

        assert_is_aborted_transaction(receiver.try_recv(), &replies);
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::None);
    }

    #[test]
    fn never_retry_on_fanout_operation_target() {
        let (request, mut receiver) = request_and_receiver(0);
        let err_string = format!("-MOVED 123 {ADDRESS}\r\n");
        let result = (OperationTarget::FanOut, 0, single_result(&err_string));
        let retry_params = RetryParams::default();
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_eq!(receiver.try_recv(), Ok(Err(to_err(&err_string))));
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::None);
    }

    #[test]
    fn should_sleep_and_retry_on_not_found_operation_target() {
        let err_string = format!("-ASK 123 {ADDRESS}\r\n");
        let err = || single_result(&err_string);

        let (request, mut receiver) = request_and_receiver(0);
        let result = (OperationTarget::NotFound, 0, err());
        let retry_params = RetryParams::default();
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_matches!(receiver.try_recv(), Err(_));
        if let Some(super::Retry::AfterSleep { request, .. }) = retry {
            assert!(get_redirect(&request).is_none());
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::RebuildSlots { from_epoch: 0 });

        // try the same, without remaining retries
        let (request, mut receiver) = request_and_receiver(retry_params.number_of_retries);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, err());
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_eq!(receiver.try_recv(), Ok(Err(to_err(&err_string))));
        assert!(retry.is_none());
        assert_eq!(next, PollFlushAction::None);
    }

    #[test]
    fn unknown_user_requested_address_returns_error_without_retry_or_recovery() {
        let retry_params = RetryParams::default();
        let (request, mut receiver) = request_and_receiver(retry_params.number_of_retries - 1);
        let error = RedisError::from((
            crate::ErrorKind::ClusterConnectionNotFound,
            "Requested connection not found",
            ADDRESS.to_string(),
        ));
        let result = (OperationTarget::UnknownUserRequestedAddress, 0, Err(error));

        let (retry, action) = choose_response(result, request, &retry_params);

        let error = receiver.try_recv().unwrap().unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::ClusterConnectionNotFound);
        assert_eq!(error.detail(), Some(ADDRESS.to_string().as_str()));
        assert!(retry.is_none());
        assert_eq!(action, PollFlushAction::None);
    }

    #[test]
    fn complete_disconnect_should_reconnect_from_initial_nodes_regardless_of_target() {
        let err = || RedisError::from((crate::ErrorKind::ClusterConnectionNotFound, ""));

        let (request, mut receiver) = request_and_receiver(0);
        let result = (OperationTarget::NotFound, 0, Err(err()));
        let retry_params = RetryParams::default();
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_matches!(receiver.try_recv(), Err(_));
        if let Some(super::Retry::MoveToPending { request, .. }) = retry {
            assert!(get_redirect(&request).is_none());
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::ReconnectFromInitialConnections);

        // try the same, with a different target
        let (request, mut receiver) = request_and_receiver(0);
        let result = (OperationTarget::Node { address: ADDRESS }, 0, Err(err()));
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_matches!(receiver.try_recv(), Err(_));
        if let Some(super::Retry::MoveToPending { request, .. }) = retry {
            assert!(get_redirect(&request).is_none());
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::ReconnectFromInitialConnections);

        // and another target
        let (request, mut receiver) = request_and_receiver(0);
        let result = (OperationTarget::FanOut, 0, Err(err()));
        let (retry, next) = choose_response(result, request, &retry_params);

        assert_matches!(receiver.try_recv(), Err(_));
        if let Some(super::Retry::MoveToPending { request, .. }) = retry {
            assert!(get_redirect(&request).is_none());
        } else {
            panic!("Expected retry");
        }
        assert_eq!(next, PollFlushAction::ReconnectFromInitialConnections);
    }
}
