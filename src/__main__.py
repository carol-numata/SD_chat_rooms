"""
Interface de linha de comando interativa.
Usa Rich para renderização no terminal.
"""

import asyncio
import argparse
import logging
import sys
from datetime import datetime

from rich.console import Console
from rich.panel import Panel
from rich.text import Text
from rich.table import Table
from rich.prompt import Prompt

from src.config import NodeConfig
from src.node import ChatNode

console = Console()

# Cores por sala (rotação)
ROOM_COLORS = [
    "cyan", "green", "magenta", "yellow", "blue",
    "red", "bright_cyan", "bright_green",
]
_room_color_map = {}
_color_idx = 0


def get_room_color(room_id: str) -> str:
    global _color_idx
    if room_id not in _room_color_map:
        _room_color_map[room_id] = ROOM_COLORS[_color_idx % len(ROOM_COLORS)]
        _color_idx += 1
    return _room_color_map[room_id]


class ChatCLI:
    """Interface interativa de chat no terminal."""

    def __init__(self, node: ChatNode):
        self.node = node
        self.current_room: str = ""
        self._running = True

        # Registra callback de exibição
        self.node.set_display_callback(self._display_message)

    async def _display_message(self, params: dict) -> None:
        """Exibe mensagem de chat no terminal."""
        sender = params.get("sender_name", "???")
        content = params.get("content", "")
        room_id = params.get("room_id", "")
        ts = params.get("timestamp", 0)

        color = get_room_color(room_id)
        room_name = room_id.split("/")[-1] if "/" in room_id else room_id

        # Não exibe mensagens do próprio usuário (já exibidas no input)
        if sender == self.node.config.username:
            return

        console.print(
            f"  [{color}][{room_name}][/{color}] "
            f"[bold]{sender}[/bold]: {content} "
            f"[dim](ts:{ts})[/dim]"
        )

    def _print_header(self):
        """Exibe cabeçalho do chat."""
        console.print(Panel(
            f"[bold cyan]Distributed Travel Chat[/bold cyan]\n"
            f"Usuário: [bold]{self.node.config.username}[/bold] | "
            f"Porta: {self.node.config.port} | "
            f"Node ID: {self.node.config.node_id}",
            title="[bold]DTC[/bold]",
            border_style="cyan",
        ))

    def _print_help(self):
        """Exibe comandos disponíveis."""
        table = Table(title="Comandos", show_header=True,
                     header_style="bold cyan", border_style="dim")
        table.add_column("Comando", style="bold")
        table.add_column("Descrição")

        commands = [
            ("/create <destino> <nome>", "Cria nova sala de chat"),
            ("/rooms", "Lista salas disponíveis"),
            ("/join <room_id>", "Ingressa em uma sala"),
            ("/leave", "Sai da sala atual"),
            ("/switch <room_id>", "Troca de sala ativa"),
            ("/members", "Lista membros da sala atual"),
            ("/peers", "Lista peers conectados"),
            ("/status", "Exibe status do nó"),
            ("/history", "Exibe histórico de mensagens"),
            ("/help", "Exibe esta ajuda"),
            ("/quit", "Encerra o programa"),
        ]

        for cmd, desc in commands:
            table.add_row(cmd, desc)

        console.print(table)

    async def run(self):
        """Loop principal da interface."""
        self._print_header()
        self._print_help()
        console.print(
            "\n[dim]Dica: crie uma sala com /create para começar![/dim]\n"
        )

        while self._running:
            try:
                # Lê input de forma não-bloqueante
                line = await asyncio.get_running_loop().run_in_executor(
                    None, lambda: input("")
                )
                line = line.strip()

                if not line:
                    continue

                if line.startswith("/"):
                    await self._handle_command(line)
                elif self.current_room:
                    await self._send_message(line)
                else:
                    console.print(
                        "[yellow]Nenhuma sala ativa. Use /create ou /join[/yellow]"
                    )

            except EOFError:
                break
            except KeyboardInterrupt:
                break
            except Exception as e:
                console.print(f"[red]Erro: {e}[/red]")

        await self.node.shutdown()

    async def _handle_command(self, line: str):
        """Processa comandos do usuário."""
        parts = line.split(maxsplit=2)
        cmd = parts[0].lower()

        if cmd == "/create":
            if len(parts) < 3:
                console.print("[yellow]Uso: /create <destino> <nome>[/yellow]")
                return
            destination = parts[1]
            name = parts[2]
            room = await self.node.create_room(name, destination)
            self.current_room = room.room_id
            console.print(
                f"[green]Sala criada: {room.name} ({room.room_id})[/green]"
            )
            console.print(f"[dim]Você é o LÍDER desta sala[/dim]")

        elif cmd == "/rooms":
            rooms = self.node.rooms.get_directory()
            if not rooms:
                console.print("[dim]Nenhuma sala conhecida[/dim]")
                return
            table = Table(title="Salas", border_style="dim")
            table.add_column("ID", style="cyan")
            table.add_column("Nome")
            table.add_column("Destino")
            table.add_column("Membros", justify="center")
            for r in rooms:
                is_current = "→ " if r.get("room_id") == self.current_room else ""
                table.add_row(
                    is_current + r.get("room_id", "")[:40],
                    r.get("name", ""),
                    r.get("destination", ""),
                    str(r.get("member_count", 0)),
                )
            console.print(table)

        elif cmd == "/join":
            if len(parts) < 2:
                console.print("[yellow]Uso: /join <room_id>[/yellow]")
                return
            room_id = parts[1]
            success = await self.node.join_room(room_id)
            if success:
                self.current_room = room_id
                console.print(f"[green]Ingressou na sala {room_id}[/green]")
            else:
                console.print("[red]Não foi possível ingressar na sala[/red]")

        elif cmd == "/leave":
            if not self.current_room:
                console.print("[yellow]Nenhuma sala ativa[/yellow]")
                return
            self.node.rooms.leave_room(self.current_room, self.node.config.node_uuid)
            console.print(f"[yellow]Saiu da sala {self.current_room}[/yellow]")
            self.current_room = ""

        elif cmd == "/switch":
            if len(parts) < 2:
                console.print("[yellow]Uso: /switch <room_id>[/yellow]")
                return
            room_id = parts[1]
            room = self.node.rooms.get_room(room_id)
            if room:
                self.current_room = room_id
                console.print(f"[green]Sala ativa: {room.name}[/green]")
            else:
                console.print("[red]Sala não encontrada[/red]")

        elif cmd == "/members":
            if not self.current_room:
                console.print("[yellow]Nenhuma sala ativa[/yellow]")
                return
            room = self.node.rooms.get_room(self.current_room)
            if room:
                table = Table(title=f"Membros - {room.name}", border_style="dim")
                table.add_column("Usuário")
                table.add_column("Role")
                table.add_column("Líder?")
                for m in room.get_members_list():
                    is_leader = "★" if m["node_uuid"] == room.leader_uuid else ""
                    table.add_row(m["username"], m["role"], is_leader)
                console.print(table)

        elif cmd == "/peers":
            table = Table(title="Peers Conectados", border_style="dim")
            table.add_column("Usuário")
            table.add_column("UUID")
            table.add_column("Node ID")
            for uid, conn in self.node.network.peers.items():
                table.add_row(conn.username, uid[:12] + "...", str(conn.node_id))
            if not self.node.network.peers:
                console.print("[dim]Nenhum peer conectado[/dim]")
            else:
                console.print(table)

        elif cmd == "/status":
            election_info = ""
            if self.current_room:
                el = self.node._elections.get(self.current_room)
                if el:
                    role = "LÍDER" if el.is_leader else "PEER"
                    election_info = f"Role (sala atual): {role}"

            leader_room = self.node._leader_room or "nenhuma"

            console.print(Panel(
                f"Estado: [bold]{self.node.state.name}[/bold]\n"
                f"Peers conectados: {self.node.network.connected_count}\n"
                f"Salas ativas: {len(self.node.rooms.get_rooms())}\n"
                f"Sala atual: {self.current_room or 'nenhuma'}\n"
                f"Líder da sala: {leader_room}\n"
                f"{election_info}\n"
                f"Lamport clock: {self.node.clock.value}",
                title="Status",
                border_style="cyan",
            ))

        elif cmd == "/history":
            if not self.current_room:
                console.print("[yellow]Nenhuma sala ativa[/yellow]")
                return
            messages = await self.node.storage.get_messages(
                self.current_room, limit=20
            )
            if not messages:
                console.print("[dim]Sem mensagens no histórico[/dim]")
                return
            for msg in messages:
                console.print(
                    f"  [dim][ts:{msg['lamport_ts']}][/dim] "
                    f"[bold]{msg['sender_name']}[/bold]: {msg['content']}"
                )

        elif cmd == "/help":
            self._print_help()

        elif cmd == "/quit":
            self._running = False

        else:
            console.print(f"[red]Comando desconhecido: {cmd}[/red]")

    async def _send_message(self, content: str):
        """Envia mensagem para a sala ativa."""
        color = get_room_color(self.current_room)
        room_name = self.current_room.split("/")[-1]
        console.print(
            f"  [{color}][{room_name}][/{color}] "
            f"[bold]{self.node.config.username}[/bold]: {content}"
        )
        await self.node.send_message(self.current_room, content)


async def main():
    """Ponto de entrada principal."""
    parser = argparse.ArgumentParser(
        description="Distributed Travel Chat - Plataforma P2P"
    )
    parser.add_argument(
        "--port", type=int, default=8765,
        help="Porta WebSocket (padrão: 8765)"
    )
    parser.add_argument(
        "--name", type=str, required=True,
        help="Nome de usuário"
    )
    parser.add_argument(
        "--bootstrap", type=str, default="",
        help="Endereço(s) de bootstrap, separados por vírgula"
    )
    parser.add_argument(
        "--debug", action="store_true",
        help="Ativa log de depuração"
    )

    args = parser.parse_args()

    # Configura logging
    log_level = logging.DEBUG if args.debug else logging.INFO
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    # Reduz verbosidade de bibliotecas
    logging.getLogger("websockets").setLevel(logging.WARNING)

    # Cria configuração
    bootstrap = (
        [b.strip() for b in args.bootstrap.split(",") if b.strip()]
        if args.bootstrap else []
    )

    config = NodeConfig(
        port=args.port,
        username=args.name,
        bootstrap_nodes=bootstrap,
    )

    # Cria nó e CLI
    node = ChatNode(config)
    cli = ChatCLI(node)

    # Inicia nó em background e CLI em foreground
    node_task = asyncio.create_task(node.start())
    await asyncio.sleep(0.5)  # Aguarda servidor iniciar

    try:
        await cli.run()
    except Exception as e:
        console.print(f"[red]Erro fatal: {e}[/red]")
    finally:
        node_task.cancel()
        try:
            await node_task
        except asyncio.CancelledError:
            pass


if __name__ == "__main__":
    asyncio.run(main())