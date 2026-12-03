"""Running version and stable image versions published to GHCR."""

import json
from pathlib import Path
import re
from time import monotonic
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import Request, urlopen

from update_bridge import DIGEST, VERSION_PATTERN as STABLE_TAG


VERSION = Path(__file__).with_name('VERSION').read_text('ascii').strip()
IMAGE_REPOSITORY = 'homomimo/telegram-forwarder-botui'
TAGS_URL = f'https://ghcr.io/v2/{IMAGE_REPOSITORY}/tags/list'
NEXT_PAGE = re.compile(r'<([^<>]+)>\s*;\s*rel\s*=\s*(?:"next"|next)(?=\s*[,;]|\s*$)')


def _anonymous_token():
    query = urlencode({'service': 'ghcr.io', 'scope': f'repository:{IMAGE_REPOSITORY}:pull'})
    with urlopen(f'https://ghcr.io/token?{query}', timeout=2) as response:
        grant = json.load(response)
    token = grant.get('token') if isinstance(grant, dict) else None
    return token if isinstance(token, str) and token else None


def fetch_latest_image_version() -> str | None:
    """Select the newest stable published tag, without registry credentials."""
    deadline = monotonic() + 5
    token = _anonymous_token()
    if not token:
        return None

    url, seen, stable = TAGS_URL, set(), set()
    endpoint = urlsplit(TAGS_URL)
    while True:
        if url in seen:
            raise ValueError('镜像标签分页链接重复')
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError('镜像标签查询超时')
        seen.add(url)
        request = Request(url)
        request.add_unredirected_header('Authorization', f'Bearer {token}')
        with urlopen(request, timeout=min(2, remaining)) as response:
            catalog = json.load(response)
            next_page = NEXT_PAGE.search(response.headers.get('Link', ''))
        if not isinstance(catalog, dict) or 'tags' not in catalog:
            raise ValueError('镜像标签列表格式无效')
        tags = catalog['tags']
        if tags is not None and not isinstance(tags, list):
            raise ValueError('镜像标签列表格式无效')
        stable.update(tag for tag in (tags or ())
                      if isinstance(tag, str) and len(tag) <= 128 and STABLE_TAG.fullmatch(tag))
        if next_page is None:
            break
        url = urljoin(url, next_page[1])
        link = urlsplit(url)
        if link[:3] != endpoint[:3] or link.fragment:
            raise ValueError('镜像标签分页链接无效')
    return max(stable, key=lambda tag: tuple(map(int, tag.split('.'))), default=None)


def fetch_image_digest(version: str) -> str | None:
    if len(version) > 128 or not STABLE_TAG.fullmatch(version):
        return None
    token = _anonymous_token()
    if not token:
        return None
    request = Request(
        f'https://ghcr.io/v2/{IMAGE_REPOSITORY}/manifests/{version}',
        headers={
            'Authorization': f'Bearer {token}',
            'Accept': ', '.join((
                'application/vnd.oci.image.index.v1+json',
                'application/vnd.docker.distribution.manifest.list.v2+json',
                'application/vnd.oci.image.manifest.v1+json',
                'application/vnd.docker.distribution.manifest.v2+json',
            )),
        },
        method='HEAD',
    )
    with urlopen(request, timeout=2) as response:
        digest = response.headers.get('Docker-Content-Digest', '')
    return digest if DIGEST.fullmatch(digest) else None
