use axum::{
    Json, Router,
    extract::{
        Path, State,
        ws::{WebSocket, WebSocketUpgrade, Message},
    },
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, delete, get, post},
};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};
use redis::aio::ConnectionManager;


#[repr(u8)]
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
enum Status {
    Delete = 0,
    Preparing = 1,
    Ready = 2,
    Taken = 3,
}
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ScopedCommand {
    restaurant: String,
    //time:
    id: usize,
    status: Status,
}
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct Command {
    //time:
    id: usize,
    status: Status,
}

async fn client() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("static/client.html"),
    )
}
async fn staff() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("static/staff.html"),
    )
}

#[derive(Clone)]
struct Restaurants {
    db: ConnectionManager,
    broadcasters: Arc<RwLock<HashMap<String, broadcast::Sender<Command>>>>,
}

impl Restaurants {
    async fn get_or_create_broadcaster(&self, name: String) -> broadcast::Receiver<Command> {
        let mut broadcasters = self.broadcasters.write().await;
        let sender = broadcasters.entry(name)
            .or_insert_with(|| broadcast::channel(1000).0 );
        sender.subscribe()
    }
    async fn subscribe(&self, name: &str) -> Option<broadcast::Receiver<Command>> {
        let broadcasters = self.broadcasters.read().await;
        broadcasters.get(name).map(|sender| sender.subscribe())
    }
}

async fn handle_state(
    State(state): State<Restaurants>,
    Path(name): Path<String>,
) -> Json<Vec<Command>> {
    let mut db = state.db;
    let keys: Vec<String> = redis::Cmd::keys(&format!("{name}/date/*"))
        .query_async(&mut db)
        .await
        .unwrap();
    let values: Vec<String> = redis::Cmd::get(&keys)
        .query_async(&mut db)
        .await
        .unwrap();
    let prefix = format!("{name}/date/");
    let res = keys.into_iter().zip(values.into_iter()).map(|(k, v)| Command {
        id: k.strip_prefix(&prefix).unwrap().parse().unwrap(),
        status: serde_json::from_str(&v).unwrap(),
    }).collect::<Vec<Command>>();
    Json(res)
}

async fn handle_socket(
    State(state): State<Restaurants>,
    Path(name): Path<String>,
    ws: WebSocketUpgrade,
) -> Result<Response, StatusCode> {
    println!("handle socket");
    let conn = state.db.clone();
    let rx = state.subscribe(&name).await.ok_or(StatusCode::NOT_FOUND)?;
    Ok(ws.on_upgrade(|ws| handle_client(name, ws, rx, conn)))
}
async fn handle_client(
    name: String,
    ws: WebSocket,
    mut rx: broadcast::Receiver<Command>,
    mut conn: ConnectionManager,
) {
    use futures_util::{StreamExt, SinkExt};
    let (mut ws_tx, mut ws_rx) = ws.split();
    let counter = format!("{name}/counter");
    let redis_task = async move {
        while let Some(msg) = ws_rx.next().await {
            if let Ok(Message::Text(msg)) = msg {
                if let Ok(command) = serde_json::from_str::<Command>(&msg) {
                    let id: usize = if command.id == 0 {
                            redis::cmd("incr").arg(&counter)
                            .query_async(&mut conn)
                            .await
                            .unwrap()
                    } else {
                        command.id
                    };
                    let status = serde_json::to_string(&command.status).unwrap();
                    let msg: String = serde_json::to_string(&ScopedCommand {
                        restaurant: name.clone(),
                        id,
                        status: command.status,
                    }).unwrap();

                    let mut pipe = redis::pipe();
                    let key = format!("{name}/date/{id}");
                    if let Status::Delete = command.status {
                        pipe.del(key).ignore()
                    } else {
                        pipe.set(format!("{name}/date/{id}"), status).ignore()
                    };
                    pipe.publish("restaurants", msg).ignore()
                        .query_async(&mut conn)
                        .await
                        .unwrap()
                } else {
                    println!("invalid message: {msg}");
                }
            } else {
                println!("{msg:?}");
                break;
            }
        }
    };
    let broadcast_task = async move {
        while let Ok(msg) = rx.recv().await {
            let msg = serde_json::to_string(&msg).unwrap();
            ws_tx.send(msg.into()).await.unwrap();
        }
    };
    tokio::select! {
        _ = redis_task => {}
        _ = broadcast_task => {}
    }
}

async fn redis_task(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<redis::PushInfo>,
    restaurants: Restaurants
) {
    loop {
        while let Some(info) = rx.recv().await {
            println!("{info:?}");
            if info.data.len() == 2 {
                if let redis::Value::BulkString(msg) = &info.data[1] {
                    let msg = std::str::from_utf8(msg).unwrap();
                    let command: ScopedCommand = serde_json::from_str(msg).unwrap();
                    let sender = restaurants.broadcasters.read().await.get(&command.restaurant).unwrap().clone();
                    sender.send(Command {
                        id: command.id,
                        status: command.status,
                    }).unwrap();
                }
            }
        }
        unreachable!();
    }
}

#[tokio::main]
async fn main() {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();

    let redis = redis::Client::open("redis://127.0.0.1/?protocol=resp3").unwrap();
    let config = redis::aio::ConnectionManagerConfig::new().set_push_sender(tx);
    let mut db = redis.get_connection_manager_with_config(config).await.unwrap();
    db.subscribe("restaurants").await.unwrap();
    let restaurants = Restaurants {
        db,
        broadcasters: Arc::new(RwLock::new(HashMap::new())),
    };
    restaurants.get_or_create_broadcaster(String::from("ptitdolmen")).await;
    restaurants.get_or_create_broadcaster(String::from("mezza")).await;

    let router = Router::new()
        .route("/{restaurant}", get(client))
        .route("/{restaurant}/", get(client))
        .route("/{restaurant}/staff", get(staff))
        .route("/{restaurant}/state", get(handle_state))
        .route("/{restaurant}/ws", any(handle_socket))
        .with_state(restaurants.clone());

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();

    tokio::select! {
        _ = axum::serve(listener, router) => {},
        _ = redis_task(rx, restaurants) => {},
    }
}
