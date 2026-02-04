use atrium_api::app::bsky::feed::describe_feed_generator::{
    FeedData, OutputData as FeedGeneratorDescription,
};
use atrium_api::app::bsky::feed::get_feed_skeleton::OutputData as FeedSkeleton;
use atrium_api::app::bsky::feed::get_feed_skeleton::Parameters as FeedSkeletonQuery;
use atrium_api::app::bsky::feed::get_feed_skeleton::ParametersData as FeedSkeletonParameters;
use atrium_api::types::Object;
use env_logger::Env;
use log::{info, warn};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::Mutex;
use warp::Filter;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Deserialize;

use crate::config::Config;
use crate::firehose::{FirehoseConnector, FirehoseEvent};
use crate::models::{Did, FeedRequest, Interaction, InteractionEvent};
use crate::utility_models::{DidDocument, Service};
use crate::{FeedResult, Post, Uri};

const FIREHOSE_ENDPOINT: &str = "bsky.network";

#[derive(Debug, Deserialize)]
struct SendInteractionsBody {
    interactions: Vec<InteractionData>,
}

#[derive(Debug, Deserialize)]
struct InteractionData {
    item: String,
    event: String,
    #[serde(rename = "feedContext")]
    feed_context: Option<String>,
}

#[derive(Debug, Deserialize)]
struct JwtPayload {
    iss: String,
}

fn extract_did_from_auth_header(auth_header: &str) -> Option<Did> {
    let token = auth_header.strip_prefix("Bearer ")?;
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return None;
    }
    let payload_bytes = URL_SAFE_NO_PAD.decode(parts[1]).ok()?;
    let payload: JwtPayload = serde_json::from_slice(&payload_bytes).ok()?;
    Some(Did(payload.iss))
}

/// A feed handler is responsible for
/// - Storing and managing firehose input.
/// - Serving responses to feed requests with `serve_feed`
///
/// One feed handler can implement any number of feeds. Feed IDs / names are specified by the `available_feeds` function, & are later referred to in the `FeedRequest::feed` field.
pub trait FeedHandler {
    fn available_feeds(&mut self) -> impl Future<Output = Vec<String>> + Send;
    fn insert_post(&mut self, post: Post) -> impl Future<Output = ()> + Send;
    fn delete_post(&mut self, uri: Uri) -> impl Future<Output = ()> + Send;
    fn insert_like(
        &mut self,
        like_uri: Uri,
        liked_post_uri: Uri,
    ) -> impl std::future::Future<Output = ()> + Send;
    fn delete_like(&mut self, like_uri: Uri) -> impl Future<Output = ()> + Send;
    fn serve_feed(&self, request: FeedRequest) -> impl Future<Output = FeedResult> + Send;
    fn handle_interactions(
        &self,
        user_did: Did,
        interactions: Vec<Interaction>,
    ) -> impl Future<Output = ()> + Send;
}

/// Starts the feed generator server & connects to the firehose.
///
/// - feed_handler: An object which handles firehose input & serve feeds. This object can implement multiple feeds.
/// - queue_limit: The maximum number of firehose updates to keep in memory at a time. If your handler does not process updates as quickly or more quickly than they are recieved updates will be stored in memory up to this limit, and then dropped if the queue is already at this limit. Currently, a reasonable limit is around 5000 updates. Around 500 firehose updates are received per second normally, but this can reach up to 3000 updates per second during replay after a reconnect.
/// - config: Configuration values, see `Config`
/// - address: The address to bind the server to
///
/// # Panics
///
/// Panics if unable to bind to the provided address.
pub async fn start(
    config: Config,
    queue_limit: usize,
    feed_handler: Arc<Mutex<impl FeedHandler + Send + 'static>>,
    address: impl Into<SocketAddr> + Send + 'static,
) {
    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();
    let address: SocketAddr = address.into();
    let did_config = config.clone();
    let did_json = warp::path(".well-known")
        .and(warp::path("did.json"))
        .and(warp::get())
        .and_then(move || did_json(did_config.clone()));

    let describe_feed_config = config.clone();
    let describe_feed_generator = warp::path("xrpc")
        .and(warp::path("app.bsky.feed.describeFeedGenerator"))
        .and(warp::get())
        .and_then({
            let feed_handler = feed_handler.clone();
            move || describe_feed_generator(describe_feed_config.clone(), feed_handler.clone())
        });

    let get_feed_skeleton = warp::path("xrpc")
        .and(warp::path("app.bsky.feed.getFeedSkeleton"))
        .and(warp::get())
        .and(warp::query::<FeedSkeletonParameters>())
        .and(warp::header::optional::<String>("authorization"))
        .and_then({
            let feed_handler = feed_handler.clone();
            move |query: FeedSkeletonParameters, auth_header: Option<String>| {
                get_feed_skeleton(query.into(), auth_header, feed_handler.clone())
            }
        });

    let send_interactions = warp::path("xrpc")
        .and(warp::path("app.bsky.feed.sendInteractions"))
        .and(warp::post())
        .and(warp::header::<String>("authorization"))
        .and(warp::body::json::<SendInteractionsBody>())
        .and_then({
            let feed_handler = feed_handler.clone();
            move |auth_header: String, body: SendInteractionsBody| {
                send_interactions(auth_header, body, feed_handler.clone())
            }
        });

    let api = did_json
        .or(describe_feed_generator)
        .or(get_feed_skeleton)
        .or(send_interactions);

    info!("Serving feed on {:?}", address);

    let routes = api.with(warp::log::custom(|info| {
        let method = info.method();
        let path = info.path();
        let status = info.status();
        let elapsed = info.elapsed().as_millis();

        if status.is_success() {
            info!(
                "Method: {}, Path: {}, Status: {}, Elapsed Time: {}ms",
                method, path, status, elapsed
            );
        } else {
            log::error!(
                "Method: {}, Path: {}, Status: {}, Elapsed Time: {}ms",
                method,
                path,
                status,
                elapsed,
            );
        }
    }));
    let feed_server = warp::serve(routes);

    let (tx, rx): (flume::Sender<FirehoseEvent>, _) = flume::unbounded();

    let feed_handler = feed_handler.clone();
    let event_handler = tokio::spawn(async move {
        while let Ok(event) = rx.recv_async().await {
            let waiting_updates = rx.len();
            if waiting_updates > queue_limit {
                warn!(
                    "{waiting_updates} updates are awaiting processing which is above the specified queue_limit. An update will be dropped to stay under the queue limit. Your feed handler may not be processing updates quickly enough."
                );
                continue;
            }
            let mut feed_handler = feed_handler.lock().await;
            match event {
                FirehoseEvent::Post(post) => {
                    feed_handler.insert_post(*post).await;
                }
                FirehoseEvent::DeletePost(uri) => {
                    feed_handler.delete_post(uri).await;
                }
                FirehoseEvent::Like(like_uri, post_uri) => {
                    feed_handler.insert_like(like_uri, post_uri).await;
                }
                FirehoseEvent::DeleteLike(uri) => {
                    feed_handler.delete_like(uri).await;
                }
            }
        }
    });

    let firehose_listener = tokio::spawn(async move {
        if let Err(e) = FirehoseConnector::run(FIREHOSE_ENDPOINT, tx).await {
            log::error!("Firehose error: {}", e);
        }
    });

    let _ = tokio::join!(feed_server.run(address), firehose_listener, event_handler);
}

async fn did_json(config: Config) -> Result<impl warp::Reply, warp::Rejection> {
    Ok(warp::reply::json(&DidDocument {
        context: vec!["https://www.w3.org/ns/did/v1".to_owned()],
        id: format!("did:web:{}", config.feed_generator_hostname),
        service: vec![Service {
            id: "#bsky_fg".to_owned(),
            type_: "BskyFeedGenerator".to_owned(),
            service_endpoint: format!("https://{}", config.feed_generator_hostname),
        }],
    }))
}

async fn describe_feed_generator(
    config: Config,
    feed_handler: Arc<Mutex<impl FeedHandler + Send>>,
) -> Result<impl warp::Reply, warp::Rejection> {
    Ok(warp::reply::json(&FeedGeneratorDescription {
        did: atrium_api::types::string::Did::new(format!(
            "did:web:{}",
            config.feed_generator_hostname
        ))
        .unwrap(),
        feeds: feed_handler
            .lock()
            .await
            .available_feeds()
            .await
            .iter()
            .map(|name| {
                Object::from(FeedData {
                    uri: format!(
                        "at://{}/app.bsky.feed.generator/{}",
                        config.publisher_did, name
                    ),
                })
            })
            .collect(),
        links: None,
    }))
}

async fn get_feed_skeleton(
    query: FeedSkeletonQuery,
    auth_header: Option<String>,
    feed_handler: Arc<Mutex<impl FeedHandler + Send>>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let user_did = auth_header.and_then(|h| extract_did_from_auth_header(&h));
    let skeleton = feed_handler
        .lock()
        .await
        .serve_feed(FeedRequest {
            cursor: query.cursor.clone(),
            limit: query.limit.map(|l| l.into()),
            feed: query.feed.split("/").last().unwrap_or("").to_string(),
            user_did,
        })
        .await;
    Ok::<warp::reply::Json, warp::Rejection>(warp::reply::json(&FeedSkeleton {
        cursor: skeleton.cursor,
        feed: skeleton
            .feed
            .into_iter()
            .map(|uri| {
                Object::from(atrium_api::app::bsky::feed::defs::SkeletonFeedPostData {
                    feed_context: None,
                    post: uri.0,
                    reason: None,
                })
            })
            .collect(),
        req_id: None,
    }))
}

async fn send_interactions(
    auth_header: String,
    body: SendInteractionsBody,
    feed_handler: Arc<Mutex<impl FeedHandler + Send>>,
) -> Result<impl warp::Reply, warp::Rejection> {
    let Some(user_did) = extract_did_from_auth_header(&auth_header) else {
        return Ok(warp::reply::with_status(
            warp::reply::json(&serde_json::json!({"error": "Invalid authorization"})),
            warp::http::StatusCode::UNAUTHORIZED,
        ));
    };

    let interactions: Vec<Interaction> = body
        .interactions
        .into_iter()
        .map(|i| Interaction {
            item: Uri(i.item),
            event: InteractionEvent::from_str(&i.event),
            feed_context: i.feed_context,
        })
        .collect();

    feed_handler
        .lock()
        .await
        .handle_interactions(user_did, interactions)
        .await;

    Ok(warp::reply::with_status(
        warp::reply::json(&serde_json::json!({})),
        warp::http::StatusCode::OK,
    ))
}
