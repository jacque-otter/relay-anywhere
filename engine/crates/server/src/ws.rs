//! WebSocket channels: /stream (video + input for the claim owner),
//! /control (request/response input), /audio (extension channel).
//! /stream and /control share one input lease (input_lease).
//!
//! /stream sending runs in its own task behind a latest-wins queue
//! (send_queue): a slow viewer drops stale deltas instead of
//! blocking its own input, frame bursts are paced toward the
//! encoder peak rate, and ping/pong RTT plus decode-wait acks feed
//! the congestion controller (adapt).
//!
//! Authentication rides the WebSocket subprotocol list exactly as
//! the portal sends it: ["nsl1", "bearer.<token>"]. The negotiated
//! subprotocol is "nsl1".

use crate::http::Context;
use crate::input_lease::{CLOSE_BUSY, CLOSE_TAKEN};
use crate::request::{respond_json, Request};
use crate::state::Access;
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use relay_engine_ports::Codec;
use relay_engine_protocol::{ClientMessage, InputRecord, ServerMessage};
use sha1::{Digest, Sha1};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, Role};
use tokio_tungstenite::WebSocketStream;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

pub async fn handle(mut socket: TcpStream, request: Request, ctx: Arc<Context>) {
    // Interactive traffic: never let Nagle batch small input/ack
    // packets behind a frame.
    let _ = socket.set_nodelay(true);
    let path = request.path().to_string();
    let query = request.query().to_string();
    let protocols = request
        .header("sec-websocket-protocol")
        .unwrap_or("")
        .to_string();
    let token = protocols
        .split(',')
        .map(|p| p.trim())
        .find_map(|p| p.strip_prefix("bearer."))
        .map(|s| s.to_string());
    let access = token.as_deref().and_then(|t| ctx.state.authenticate(t));
    let Some(access) = access else {
        respond_json(&mut socket, 401, serde_json::json!({ "error": "unauthorized" })).await;
        return;
    };
    // The HTTP layer already consumed the upgrade request, so the
    // handshake is completed here by hand (RFC 6455 §4.2.2) and the
    // socket is then wrapped as an established server WebSocket.
    let Some(key) = request.header("sec-websocket-key").map(|s| s.to_string()) else {
        respond_json(&mut socket, 400, serde_json::json!({ "error": "missing_websocket_key" })).await;
        return;
    };
    let mut hasher = Sha1::new();
    hasher.update(key.as_bytes());
    hasher.update(WS_GUID.as_bytes());
    let accept = base64::engine::general_purpose::STANDARD.encode(hasher.finalize());
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-accept: {accept}\r\nsec-websocket-protocol: nsl1\r\n\r\n"
    );
    if socket.write_all(response.as_bytes()).await.is_err() {
        return;
    }
    let ws = WebSocketStream::from_raw_socket(socket, Role::Server, None).await;
    match path.as_str() {
        "/stream" => {
            let claim = query.contains("take=1");
            // Codec negotiation: a viewer that can decode HEVC (or
            // one that cannot and needs the engine off HEVC) names
            // its choice; the capture worker performs the switch.
            let negotiated = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("codec="))
                .and_then(Codec::parse);
            if let Some(codec) = negotiated {
                ctx.state.request_codec(codec);
            }
            // Cursor position is a protocol extension older viewers
            // reject; only send it to viewers that opted in.
            let cursor_position = query.split('&').any(|kv| kv == "cursor=1");
            crate::stream::run_stream(ws, ctx, access, claim, cursor_position).await;
        }
        "/control" => {
            if access == Access::Watch {
                return;
            }
            run_control(ws, ctx, access).await;
        }
        "/audio" => {
            if !ctx.audio_enabled {
                return;
            }
            run_audio(ws, ctx).await;
        }
        "/files" => {
            if !matches!(access, Access::Control | Access::Full) || ctx.files.is_none() {
                return;
            }
            crate::files_channel::run_files(ws, ctx).await;
        }
        _ => {}
    }
}

pub fn close_message(code: u16, reason: &'static str) -> Message {
    Message::Close(Some(CloseFrame {
        code: code.into(),
        reason: reason.into(),
    }))
}

async fn run_control(
    ws: tokio_tungstenite::WebSocketStream<TcpStream>,
    ctx: Arc<Context>,
    access: Access,
) {
    let state = ctx.state.clone();
    let connection = state.connection_id();
    let (mut sink, mut stream) = ws.split();
    let Some(mut evicted) = state
        .input_lease
        .acquire(connection, access != Access::Full)
    else {
        let _ = sink.send(close_message(CLOSE_BUSY, "busy")).await;
        return;
    };
    let (w, h) = *state.geometry.lock().unwrap();
    let ready = ServerMessage::ControlReady {
        generation: state.generation.load(Ordering::Relaxed),
        width: w as u16,
        height: h as u16,
    };
    if sink
        .send(Message::Binary(ready.encode().into()))
        .await
        .is_ok()
    {
        loop {
            let incoming = tokio::select! {
                // Checked first, so input already queued behind a
                // takeover is dropped instead of applied.
                biased;
                _ = &mut evicted => {
                    let _ = sink.send(close_message(CLOSE_TAKEN, "taken")).await;
                    break;
                }
                incoming = stream.next() => incoming,
            };
            match incoming {
                Some(Ok(Message::Binary(data))) => {
                    if let Ok(ClientMessage::Input {
                        generation,
                        sequence,
                        record,
                    }) = ClientMessage::parse(&data)
                    {
                        let status = match InputRecord::decode(&record) {
                            Ok(record) => {
                                let Some(response) = state
                                    .input_lease
                                    .dispatch_if_held(connection, || ctx.input.enqueue(record))
                                else {
                                    let _ = sink.send(close_message(CLOSE_TAKEN, "taken")).await;
                                    break;
                                };
                                response.await.unwrap_or(1)
                            }
                            Err(_) => 1,
                        };
                        let response = ServerMessage::InputResponse {
                            generation,
                            sequence,
                            status,
                        };
                        if sink
                            .send(Message::Binary(response.encode().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {}
            }
        }
    }
    state.input_lease.release_with(connection, || {
        ctx.input.apply_nowait(InputRecord::ReleaseAll);
    });
}

async fn run_audio(ws: tokio_tungstenite::WebSocketStream<TcpStream>, ctx: Arc<Context>) {
    let (mut sink, mut stream) = ws.split();
    let mut frames = ctx.state.audio_frames.subscribe();
    loop {
        tokio::select! {
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            frame = frames.recv() => {
                match frame {
                    Ok(bytes) => {
                        if sink.send(Message::Binary(bytes.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(_) => break,
                }
            }
        }
    }
}
