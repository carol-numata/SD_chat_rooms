"""
Protocolo de mensagens JSON-RPC 2.0.
Define funções para criar e parsear mensagens padronizadas.
"""

import json
import uuid
from typing import Any, Dict, Optional
from datetime import datetime, timezone

from src.config import JSONRPC_VERSION

def create_message(
    method: str,
    params: Dict[str, Any],
    msg_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Cria uma mensagem JSON-RPC 2.0.

    Se msg_id for None, a mensagem é uma notificação (sem resposta esperada).
    Se msg_id for fornecido ou auto-gerado, espera-se resposta.
    """
    message = {
        "jsonrpc": JSONRPC_VERSION,
        "method": method,
        "params": params,
    }
    if msg_id is not None:
        message["id"] = msg_id
    return message


def create_request(
    method: str,
    params: Dict[str, Any],
) -> Dict[str, Any]:
    """Cria uma mensagem JSON-RPC com ID (request-reply)."""
    return create_message(method, params, msg_id=str(uuid.uuid4()))


def create_notification(
    method: str,
    params: Dict[str, Any],
) -> Dict[str, Any]:
    """Cria uma notificação JSON-RPC (sem resposta esperada)."""
    return create_message(method, params, msg_id=None)


def create_response(
    msg_id: str,
    result: Any,
) -> Dict[str, Any]:
    """Cria uma resposta JSON-RPC de sucesso."""
    return {
        "jsonrpc": JSONRPC_VERSION,
        "result": result,
        "id": msg_id,
    }


def create_error_response(
    msg_id: Optional[str],
    code: int,
    message: str,
    data: Any = None,
) -> Dict[str, Any]:
    """Cria uma resposta JSON-RPC de erro."""
    error = {"code": code, "message": message}
    if data is not None:
        error["data"] = data
    resp = {
        "jsonrpc": JSONRPC_VERSION,
        "error": error,
    }
    if msg_id is not None:
        resp["id"] = msg_id
    return resp


def serialize(message: Dict[str, Any]) -> str:
    """Serializa mensagem para JSON string."""
    return json.dumps(message, ensure_ascii=False, separators=(",", ":"))


def deserialize(data: str) -> Dict[str, Any]:
    """Deserializa JSON string para mensagem."""
    msg = json.loads(data)
    if msg.get("jsonrpc") != JSONRPC_VERSION:
        raise ValueError(f"Versão JSON-RPC inválida: {msg.get('jsonrpc')}")
    return msg


def is_request(msg: Dict[str, Any]) -> bool:
    """Verifica se a mensagem é um request (tem id e method)."""
    return "method" in msg and "id" in msg and msg["id"] is not None


def is_notification(msg: Dict[str, Any]) -> bool:
    """Verifica se a mensagem é uma notificação (method sem id)."""
    return "method" in msg and ("id" not in msg or msg["id"] is None)


def is_response(msg: Dict[str, Any]) -> bool:
    """Verifica se a mensagem é uma resposta (result ou error)."""
    return "result" in msg or "error" in msg


def wall_clock_now() -> str:
    """Retorna timestamp ISO 8601 UTC atual."""
    return datetime.now(timezone.utc).isoformat()


# ── Construtores de mensagens específicas ──

def chat_send_msg(sender_id: str, room_id: str, content: str,
                  lamport_ts: int, sender_name: str,
                  signature: str = "") -> Dict[str, Any]:
    """Cria mensagem chat.send (peer → líder)."""
    return create_request("chat.send", {
        "sender_id": sender_id,
        "room_id": room_id,
        "content": content,
        "timestamp": lamport_ts,
        "wall_clock": wall_clock_now(),
        "sender_name": sender_name,
        "signature": signature,
    })


def chat_broadcast_msg(sender_id: str, room_id: str, content: str,
                       lamport_ts: int, sender_name: str,
                       original_msg_id: str,
                       signature: str = "") -> Dict[str, Any]:
    """Cria mensagem chat.broadcast (líder → peers)."""
    return create_notification("chat.broadcast", {
        "sender_id": sender_id,
        "room_id": room_id,
        "content": content,
        "timestamp": lamport_ts,
        "wall_clock": wall_clock_now(),
        "sender_name": sender_name,
        "original_msg_id": original_msg_id,
        "signature": signature,
    })


def room_join_msg(node_id: str, room_id: str,
                  username: str) -> Dict[str, Any]:
    """Cria mensagem room.join."""
    return create_request("room.join", {
        "node_id": node_id,
        "room_id": room_id,
        "username": username,
    })


def room_leave_msg(node_id: str, room_id: str) -> Dict[str, Any]:
    """Cria mensagem room.leave."""
    return create_notification("room.leave", {
        "node_id": node_id,
        "room_id": room_id,
    })


def room_members_msg(room_id: str,
                     members: list) -> Dict[str, Any]:
    """Cria mensagem room.members (líder → peers)."""
    return create_notification("room.members", {
        "room_id": room_id,
        "members": members,
    })


def election_start_msg(sender_id: int,
                       room_id: str) -> Dict[str, Any]:
    """Cria mensagem election.start."""
    return create_notification("election.start", {
        "sender_id": sender_id,
        "room_id": room_id,
    })


def election_ok_msg(responder_id: int,
                    room_id: str) -> Dict[str, Any]:
    """Cria mensagem election.ok."""
    return create_notification("election.ok", {
        "responder_id": responder_id,
        "room_id": room_id,
    })


def election_coordinator_msg(leader_id: int,
                             room_id: str,
                             leader_uuid: str) -> Dict[str, Any]:
    """Cria mensagem election.coordinator."""
    return create_notification("election.coordinator", {
        "leader_id": leader_id,
        "room_id": room_id,
        "leader_uuid": leader_uuid,
    })


def heartbeat_ping_msg(leader_id: str,
                       room_id: str) -> Dict[str, Any]:
    """Cria heartbeat ping (líder → peers)."""
    return create_notification("heartbeat.ping", {
        "leader_id": leader_id,
        "room_id": room_id,
        "timestamp": wall_clock_now(),
    })


def heartbeat_pong_msg(node_id: str,
                       room_id: str) -> Dict[str, Any]:
    """Cria heartbeat pong (peer → líder)."""
    return create_notification("heartbeat.pong", {
        "node_id": node_id,
        "room_id": room_id,
        "timestamp": wall_clock_now(),
    })


def replication_sync_msg(room_id: str, messages: list,
                         merkle_root: str) -> Dict[str, Any]:
    """Cria mensagem de sincronização de réplica."""
    return create_request("replication.sync", {
        "room_id": room_id,
        "messages": messages,
        "merkle_root": merkle_root,
    })


def replication_ack_msg(room_id: str,
                        success: bool) -> Dict[str, Any]:
    """Cria ACK de replicação."""
    return create_notification("replication.ack", {
        "room_id": room_id,
        "success": success,
    })


def discovery_announce_msg(node_uuid: str, node_id: int,
                           host: str, port: int,
                           username: str,
                           public_key_hex: str) -> Dict[str, Any]:
    """Cria anúncio de descoberta via UDP."""
    return {
        "type": "discovery.announce",
        "node_uuid": node_uuid,
        "node_id": node_id,
        "host": host,
        "port": port,
        "username": username,
        "public_key": public_key_hex,
    }


def auth_challenge_msg(nonce_hex: str) -> Dict[str, Any]:
    """Cria challenge de autenticação."""
    return create_request("auth.challenge", {
        "nonce": nonce_hex,
    })


def auth_response_msg(public_key_hex: str,
                      signature_hex: str,
                      node_uuid: str,
                      node_id: int,
                      username: str,
                      msg_id: str) -> Dict[str, Any]:
    """Cria resposta ao challenge."""
    return create_response(msg_id, {
        "public_key": public_key_hex,
        "signature": signature_hex,
        "node_uuid": node_uuid,
        "node_id": node_id,
        "username": username,
    })