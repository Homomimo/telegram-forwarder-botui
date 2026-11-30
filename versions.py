"""Running version and stable image versions published to GHCR."""

import json
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from update_bridge import DIGEST, VERSION_PATTERN as STABLE_TAG


VERSION = Path(__file__).with_name('VERSION').read_text('ascii').strip()
IMAGE_REPOSITORY = 'homomimo/telegram-forwarder-botui'


def _anonymous_token():
    query = urlencode({'service': 'ghcr.io', 'scope': f'repository:{IMAGE_REPOSITORY}:pull'})
    with urlopen(f'https://ghcr.io/token?{query}', timeout=2) as response:
        grant = json.load(response)
    token = grant.get('token') if isinstance(grant, dict) else None
    return token if isinstance(token, str) and token else None


def fetch_latest_image_version() -> str | None:
    """Select the newest stable published tag, without registry credentials."""
    token = _anonymous_token()
    if not token:
        return None

    request = Request(f'https://ghcr.io/v2/{IMAGE_REPOSITORY}/tags/list',
                      headers={'Authorization': f'Bearer {token}'})
    with urlopen(request, timeout=2) as response:
        catalog = json.load(response)
    tags = catalog.get('tags') if isinstance(catalog, dict) else None
    if not isinstance(tags, list):
        return None
    stable = (tag for tag in tags if isinstance(tag, str) and len(tag) <= 128 and STABLE_TAG.fullmatch(tag))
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
