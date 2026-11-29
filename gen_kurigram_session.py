"""Generate an optional Kurigram user session for a local deployment."""

import asyncio
import os

from pyrogram import Client


async def main():
    api_id = int(os.getenv('API_ID') or input('API ID: ').strip())
    api_hash = os.getenv('API_HASH') or input('API Hash: ').strip()
    print('正在生成 Kurigram 用户会话。')
    async with Client('relay-user', api_id=api_id, api_hash=api_hash, in_memory=True) as client:
        me = await client.get_me()
        if me is None or me.is_bot:
            raise SystemExit('仅支持用户账号，未导出会话。')
        session = await client.export_session_string()
    print('KURIGRAM_USER_SESSION_STRING=' + session)


if __name__ == '__main__':
    asyncio.run(main())
