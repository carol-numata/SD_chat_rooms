"""
Lançador do modo web.

Sobe um ChatNode normal (mesma configuração do CLI) e, no lugar da
interface Rich no terminal, sobe o WebGateway para o navegador.

Uso:
    python -m src.web --name carol
    python -m src.web --name bob --port 8766 --web-port 8081 --bootstrap 127.0.0.1:8765
"""

import asyncio
import argparse
import logging

from src.config import NodeConfig
from src.node import ChatNode
from src.web.gateway import WebGateway


async def main() -> None:
    parser = argparse.ArgumentParser(
        description="Distributed Travel Chat — modo web (gateway p/ navegador)"
    )
    parser.add_argument("--name", required=True, help="Nome de usuário")
    parser.add_argument("--port", type=int, default=8765,
                        help="Porta WebSocket entre peers (padrão: 8765)")
    parser.add_argument("--web-port", type=int, default=8080,
                        help="Porta do gateway para o navegador (padrão: 8080)")
    parser.add_argument("--web-host", default="0.0.0.0",
                        help="Host do gateway web (padrão: 0.0.0.0)")
    parser.add_argument("--bootstrap", default="",
                        help="Endereço(s) de bootstrap, separados por vírgula")
    parser.add_argument("--debug", action="store_true", help="Log de depuração")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("websockets").setLevel(logging.WARNING)

    bootstrap = [b.strip() for b in args.bootstrap.split(",") if b.strip()]

    config = NodeConfig(
        port=args.port,
        username=args.name,
        bootstrap_nodes=bootstrap,
    )

    node = ChatNode(config)
    gateway = WebGateway(node, web_host=args.web_host, web_port=args.web_port)

    # Nó em background; gateway em foreground (ambos no mesmo event loop).
    node_task = asyncio.create_task(node.start())
    await asyncio.sleep(0.5)  # deixa o servidor de peers subir

    print("\n" + "=" * 58)
    print(f"  Nó '{args.name}' no ar.")
    print(f"  Peers WebSocket : ws://0.0.0.0:{args.port}")
    print(f"  Gateway web     : ws://localhost:{args.web_port}")
    print(f"  Abra o frontend (dtc-frontend.html) e conecte em")
    print(f"  ws://localhost:{args.web_port}")
    print("=" * 58 + "\n")

    try:
        await gateway.start()
    finally:
        node_task.cancel()
        try:
            await node_task
        except asyncio.CancelledError:
            pass
        await node.shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
