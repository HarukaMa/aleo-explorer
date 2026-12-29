import asyncio
from typing import Self, Optional, Any, Iterable, cast

from db import Database
from util import arc0137


class UIAddress:

    def __init__(self, address: str, name: Optional[str] = None, tag: Optional[str] = None,
                 link: Optional[str] = None, logo: Optional[str] = None):
        self.address = address
        self.name = name
        self.tag = tag
        self.link = link
        self.logo = logo

    async def resolve(self, db: Database) -> Self:
        if self.name is None:
            self.name = await arc0137.get_primary_name_from_address(db, self.address)
        self.tag = await db.get_address_tag(self.address)
        self.link, self.logo = await db.get_validator_link_and_logo(self.address)
        return self

    @classmethod
    async def resolve_many(cls, db: Database, addresses: Iterable[str]) -> dict[str, "UIAddress"]:
        unique_addresses = list(dict.fromkeys(addresses))
        if not unique_addresses:
            return {}
        names, display_info = await asyncio.gather(
            arc0137.get_primary_names_from_addresses(db, unique_addresses),
            db.get_address_display_info(unique_addresses),
        )
        result: dict[str, UIAddress] = {}
        for address in unique_addresses:
            tag, link, logo = display_info.get(address, (None, None, None))
            result[address] = cls(
                address,
                name=names.get(address),
                tag=tag,
                link=link,
                logo=logo,
            )
        return result

    def to_partial_json(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "tag": self.tag,
            "link": self.link,
            "logo": self.logo,
        }

    def __str__(self) -> str:
        return self.tag or self.name or self.address

    def address_trunc(self) -> str:
        return self.address[:11] + "..." + self.address[-6:]

    def trunc(self) -> str:
        return self.tag or self.name or self.address_trunc()

    @staticmethod
    async def resolve_recursive_detached(data: Any, db: Database, partial: dict[str, dict[str, Any]]) -> dict[str, Any]:
        def is_address_str(s: Any) -> bool:
            if not isinstance(s, str):
                return False
            return s.startswith("aleo1") and len(s) == 63

        entries: list[tuple[str, Optional[UIAddress]]] = []
        instances: dict[str, list[UIAddress]] = {}
        seen: set[str] = set()

        def collect_address(address: str, instance: Optional[UIAddress]) -> None:
            if address in partial:
                return
            if instance is not None:
                instances.setdefault(address, []).append(instance)
                if address in seen:
                    return
            elif address in seen:
                return
            seen.add(address)
            entries.append((address, instance))

        def collect(node: Any) -> None:
            if isinstance(node, dict):
                node = cast(dict[Any, Any], node)
                for k, v in node.items():
                    if is_address_str(k):
                        collect_address(k, None)
                    collect(v)
            elif isinstance(node, list):
                node = cast(list[Any], node)
                for v in node:
                    collect(v)
            elif isinstance(node, UIAddress):
                collect_address(node.address, node)
            elif is_address_str(node):
                collect_address(node, None)

        collect(data)

        resolved_map = await UIAddress.resolve_many(db, [address for address, _ in entries])

        for address, first_instance in entries:
            resolved = resolved_map.get(address)
            name = resolved.name if resolved is not None else None
            tag = resolved.tag if resolved is not None else None
            link = resolved.link if resolved is not None else None
            logo = resolved.logo if resolved is not None else None
            for instance in instances.get(address, []):
                if instance.name is None:
                    instance.name = name
                instance.tag = tag
                instance.link = link
                instance.logo = logo
            if first_instance is not None:
                partial[address] = first_instance.to_partial_json()
            else:
                partial[address] = {
                    "name": name,
                    "tag": tag,
                    "link": link,
                    "logo": logo,
                }
        return partial