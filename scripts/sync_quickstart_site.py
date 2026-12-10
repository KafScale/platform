#!/usr/bin/env python3
# Copyright 2026 KafScale team.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import json
import pathlib
import posixpath
import re
import urllib.parse

PAGES = {
    "docs/local-quickstart.md": ("local-quickstart", "Try KafScale locally", 1),
    "docs/quickstart.md": ("quickstart", "Kubernetes and Helm quick start", 2),
    "docs/s3-connection.md": ("s3-connection", "Connect your S3", 3),
    "docs/cli-install.md": ("cli-install", "Install the native CLI", 4),
    "docs/operations.md": ("operations", "Operations", 5),
    "docs/schema-registry.md": ("schema-registry", "Schema registry", 6),
    "docs/kafka-authentication.md": ("kafka-authentication", "Kafka client authentication", 7),
    "docs/upgrade/v2.2.0-to-v2.3.0.md": ("upgrade-v2.2.0-to-v2.3.0", "Upgrade v2.2.0 to v2.3.0", 8),
}
SITE_FILES = {
    **{rel: "_docs/" + info[0] + ".md" for rel, info in PAGES.items()},
    "docs/metrics.md": "_docs/metrics.md",
    "docs/ops-api.md": "_docs/ops-api.md",
    "docs/protocol.md": "_docs/protocol.md",
    "docs/supported.md": "supported.md",
    "docs/upgrade-compatibility.md": "_docs/upgrade-compatibility.md",
    "docs/upgrade/README.md": "_docs/upgrade.md",
    "docs/upgrade/compatibility-reference.md": "_docs/upgrade-compatibility-reference.md",
    "docs/upgrade/storage-layout.md": "_docs/upgrade-storage-layout.md",
    "docs/upgrade/v1-to-v2.0.1.md": "_docs/upgrade-v1-to-v2.0.1.md",
    "docs/upgrade/v2.0.1-to-v2.1.0.md": "_docs/upgrade-v2.0.1-to-v2.1.0.md",
    "docs/upgrade/v2.1.0-to-v2.2.0.md": "_docs/upgrade-v2.1.0-to-v2.2.0.md",
    "docs/quantum-resistance.md": "_docs/quantum-resistant.md",
}
PERMALINK = re.compile(r"^permalink:\s*[\"']?([^\"'\s]+)", re.MULTILINE)
LINK = re.compile(r"(\]\()([^\s)]+)(\))")


def front_matter(text):
    if not text.startswith("---\n"):
        return ""
    end = text.find("\n---\n", 4)
    return "" if end == -1 else text[4:end + 1]


def site_links(site, destinations):
    links = {}
    for rel, site_file in SITE_FILES.items():
        destination = destinations.get(rel) or checked_destination(site, site_file)
        if not destination.is_file():
            continue
        front = front_matter(destination.read_text())
        permalink = PERMALINK.search(front)
        if permalink:
            links[rel] = permalink[1]
    for rel, (slug, _, _) in PAGES.items():
        links.setdefault(rel, "/" + slug + "/")
    return links


def rewrite_links(source, text, links=None):
    if links is None:
        links = {rel: "/" + info[0] + "/" for rel, info in PAGES.items()}

    def replace(match):
        target = urllib.parse.urlsplit(match[2])
        if target.scheme or target.netloc or not target.path or target.path.startswith("/"):
            return match[0]
        path = posixpath.normpath(posixpath.join(posixpath.dirname(source), target.path))
        if path in links:
            url = links[path]
        else:
            url = "https://github.com/KafScale/platform/blob/v2.3.1/" + path
        if target.query:
            url += "?" + target.query
        if target.fragment:
            url += "#" + target.fragment
        return match[1] + url + match[3]

    result, fence = [], None
    for line in text.splitlines(keepends=True):
        marker = re.match(r"^\s*(`{3,}|~{3,})", line)
        if marker:
            if fence is None:
                fence = marker[1][0]
            elif marker[1][0] == fence:
                fence = None
            result.append(line)
        else:
            result.append(line if fence else LINK.sub(replace, line))
    return "".join(result)


def checked_destination(site, path):
    destination = site / path
    for item in (destination, *destination.parents):
        if item.is_symlink():
            raise ValueError(f"site path is a symlink: {item}")
        if item == site:
            break
    return destination


def sync(source, site):
    source, site = pathlib.Path(source).absolute(), pathlib.Path(site).absolute()
    index = checked_destination(site, "index.md")
    old = '<a class="button" href="/quickstart/">Get started</a>'
    new = '<a class="button" href="/local-quickstart/">Get started</a>'
    homepage = index.read_text()
    if old not in homepage and new not in homepage:
        raise ValueError("homepage Get started link was not found")
    destinations = {rel: checked_destination(site, "_docs/" + info[0] + ".md")
                    for rel, info in PAGES.items()}
    links = site_links(site, destinations)
    for rel, (slug, title, order) in PAGES.items():
        destination = destinations[rel]
        front = ("---\nlayout: doc\ntitle: " + json.dumps(title) + "\npermalink: /" + slug
                 + "/\nnav_title: " + json.dumps(title) + "\nnav_order: " + str(order) + "\n---\n")
        if destination.exists():
            previous = destination.read_text()
            if previous.startswith("---\n"):
                end = previous.find("\n---\n", 4)
                if end == -1:
                    raise ValueError(f"invalid front matter: {destination}")
                front = previous[:end + 5]
        destination.parent.mkdir(parents=True, exist_ok=True)
        body = rewrite_links(rel, (source / rel).read_text(), links)
        destination.write_text(front + "\n" + body.rstrip("\n") + "\n")
    index.write_text(homepage.replace(old, new))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish user documentation to the website.")
    parser.add_argument("--source", required=True)
    parser.add_argument("--site", required=True)
    args = parser.parse_args()
    sync(args.source, args.site)
