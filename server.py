# -*- coding: utf-8 -*-
"""Простой TCP-сервер комнат для платформера. Только стандартная библиотека Python."""
import asyncio
import json
import secrets

HOST = '0.0.0.0'
PORT = 8765
MAX_PLAYERS_PER_ROOM = 4
rooms = {}


def encode(message):
    return (json.dumps(message, ensure_ascii=False) + '\n').encode('utf-8')


async def send(writer, message):
    writer.write(encode(message))
    await writer.drain()


async def broadcast(room_code):
    room = rooms.get(room_code)
    if not room:
        return
    players = []
    for player_id, item in room.items():
        players.append({
            'id': player_id,
            'name': item['name'],
            'x': item.get('x', 100),
            'y': item.get('y', 800),
            'direction': item.get('direction', 1)
        })
    message = encode({'type': 'snapshot', 'players': players})
    dead = []
    for player_id, item in list(room.items()):
        try:
            item['writer'].write(message)
            await item['writer'].drain()
        except (ConnectionError, OSError):
            dead.append(player_id)
    for player_id in dead:
        room.pop(player_id, None)
    if not room:
        rooms.pop(room_code, None)


async def handle_client(reader, writer):
    room_code = None
    player_id = secrets.token_hex(4)
    try:
        raw = await asyncio.wait_for(reader.readline(), timeout=15)
        if not raw:
            return
        request = json.loads(raw.decode('utf-8'))
        action = request.get('type')
        name = str(request.get('name', 'Игрок'))[:18] or 'Игрок'

        if action == 'create':
            room_code = secrets.token_hex(3).upper()
            while room_code in rooms:
                room_code = secrets.token_hex(3).upper()
            rooms[room_code] = {}
        elif action == 'join':
            room_code = str(request.get('room', '')).upper()
            if room_code not in rooms:
                await send(writer, {'type': 'error', 'message': 'Комната не найдена. Проверь код.'})
                return
        else:
            await send(writer, {'type': 'error', 'message': 'Неизвестная команда.'})
            return

        room = rooms[room_code]
        if len(room) >= MAX_PLAYERS_PER_ROOM:
            await send(writer, {'type': 'error', 'message': 'Комната заполнена (максимум 4 игрока).'})
            return

        existing = [
            {'id': pid, 'name': item['name'], 'x': item.get('x', 100),
             'y': item.get('y', 800), 'direction': item.get('direction', 1)}
            for pid, item in room.items()
        ]
        room[player_id] = {
            'name': name, 'writer': writer,
            'x': 100, 'y': 800, 'direction': 1
        }
        await send(writer, {
            'type': 'joined', 'player_id': player_id,
            'room': room_code, 'players': existing
        })
        await broadcast(room_code)

        while True:
            raw = await reader.readline()
            if not raw:
                break
            message = json.loads(raw.decode('utf-8'))
            if message.get('type') == 'state':
                item = rooms.get(room_code, {}).get(player_id)
                if item is None:
                    break
                item['x'] = max(-100, min(2000, int(message.get('x', 100))))
                item['y'] = max(-100, min(2000, int(message.get('y', 800))))
                item['direction'] = -1 if int(message.get('direction', 1)) < 0 else 1
                await broadcast(room_code)
    except (asyncio.TimeoutError, UnicodeDecodeError, json.JSONDecodeError, ValueError, ConnectionError) as error:
        try:
            await send(writer, {'type': 'error', 'message': str(error)[:120]})
        except Exception:
            pass
    finally:
        if room_code and room_code in rooms:
            rooms[room_code].pop(player_id, None)
            if not rooms[room_code]:
                rooms.pop(room_code, None)
            else:
                await broadcast(room_code)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def main():
    server = await asyncio.start_server(handle_client, HOST, PORT)
    print(f'Сервер платформера запущен: {HOST}:{PORT}')
    print('Оставь это окно открытым, пока друзья играют.')
    async with server:
        await server.serve_forever()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print('Сервер остановлен.')
