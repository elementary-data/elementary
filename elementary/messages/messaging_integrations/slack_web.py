import json
import re
import ssl
import time
from http.client import HTTPException
from typing import Any, Dict, Iterator, List, NoReturn, Optional

from ratelimit import limits, sleep_and_retry
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError, SlackClientError
from slack_sdk.http_retry.builtin_handlers import RateLimitErrorRetryHandler
from typing_extensions import TypeAlias

from elementary.messages.blocks import Icon
from elementary.messages.formats.block_kit import (
    FormattedBlockKitMessage,
    format_block_kit,
)
from elementary.messages.message_body import MessageBody
from elementary.messages.messaging_integrations.base_messaging_integration import (
    BaseMessagingIntegration,
    MessageSendResult,
    ReactionAction,
)
from elementary.messages.messaging_integrations.exceptions import (
    MessagingIntegrationDestinationNotFoundError,
    MessagingIntegrationError,
)
from elementary.tracking.tracking_interface import Tracking
from elementary.utils.log import get_logger
from elementary.utils.pydantic_shim import BaseModel

logger = get_logger(__name__)

ONE_MINUTE = 60
ONE_SECOND = 1
PUBLIC_CHANNEL_ID_PATTERN = re.compile(r"C[A-Z0-9]{8,}")


Channel: TypeAlias = str

ICON_TO_SLACK_EMOJI_NAME = {
    Icon.RED_TRIANGLE: "small_red_triangle",
    Icon.X: "x",
    Icon.WARNING: "warning",
    Icon.EXCLAMATION: "exclamation",
    Icon.CHECK: "white_check_mark",
    Icon.MAGNIFYING_GLASS: "mag_right",
    Icon.HAMMER_AND_WRENCH: "hammer_and_wrench",
    Icon.POLICE_LIGHT: "rotating_light",
    Icon.INFO: "information_source",
    Icon.EYE: "eye",
    Icon.GEAR: "gear",
    Icon.BELL: "bell",
    Icon.GEM: "gem",
    Icon.SPARKLES: "sparkles",
    Icon.LINK: "link",
    Icon.NEW: "new",
}

# Reactions are best effort: e.g. a token without the reactions:write scope, or a
# reaction that is already there, must never fail the caller.
_SKIPPED_REACTION_ERRORS = frozenset(
    {
        "missing_scope",
        "not_allowed_token_type",
        "already_reacted",
        "no_reaction",
        "message_not_found",
        "channel_not_found",
        "not_in_channel",
        "is_archived",
        "thread_locked",
    }
)


class SlackWebMessageContext(BaseModel):
    id: str
    channel: Channel


class SlackWebMessagingIntegration(
    BaseMessagingIntegration[Channel, SlackWebMessageContext]
):
    def __init__(
        self,
        client: WebClient,
        tracking: Optional[Tracking] = None,
        reply_broadcast: bool = False,
    ) -> None:
        self.client = client
        self.tracking = tracking
        self._email_to_user_id_cache: Dict[str, str] = {}
        self._handle_to_user_id_cache: Optional[Dict[str, str]] = None
        self._handle_to_usergroup_id_cache: Optional[Dict[str, str]] = None
        self._list_users_page = sleep_and_retry(
            limits(calls=20, period=ONE_MINUTE)(self._request_users_page)
        )
        self.reply_broadcast = reply_broadcast

    @classmethod
    def from_token(
        cls,
        token: str,
        tracking: Optional[Tracking] = None,
        ssl_context: Optional[ssl.SSLContext] = None,
        **kwargs: Any,
    ) -> "SlackWebMessagingIntegration":
        client = WebClient(token=token, ssl=ssl_context)
        client.retry_handlers.append(RateLimitErrorRetryHandler(max_retry_count=5))
        return cls(client, tracking, **kwargs)

    def parse_message_context(self, context: dict[str, Any]) -> SlackWebMessageContext:
        return SlackWebMessageContext(**context)

    def supports_reply(self) -> bool:
        return True

    def supports_reactions(self) -> bool:
        return True

    def supports_actions(self) -> bool:
        return True

    def send_message(
        self, destination: Channel, body: MessageBody
    ) -> MessageSendResult[SlackWebMessageContext]:
        formatted_message = format_block_kit(body, self.resolve_user_id)
        return self._send_message(destination, formatted_message)

    def reply_to_message(
        self,
        destination: Channel,
        message_context: SlackWebMessageContext,
        body: MessageBody,
    ) -> MessageSendResult[SlackWebMessageContext]:
        formatted_message = format_block_kit(body, self.resolve_user_id)
        return self._send_message(
            destination,
            formatted_message,
            thread_ts=message_context.id,
            reply_broadcast=self.reply_broadcast,
        )

    def react_to_message(
        self,
        destination: Channel,
        message_context: SlackWebMessageContext,
        icon: Icon,
        action: ReactionAction = ReactionAction.ADD,
    ) -> None:
        emoji_name = ICON_TO_SLACK_EMOJI_NAME.get(icon)
        if emoji_name is None:
            logger.debug(f"Skipping Slack reaction: no emoji for icon {icon.value}")
            return
        method = (
            self.client.reactions_add
            if action == ReactionAction.ADD
            else self.client.reactions_remove
        )
        channel = message_context.channel
        timestamp = message_context.id
        try:
            method(channel=channel, timestamp=timestamp, name=emoji_name)
        except SlackApiError as err:
            err_type = _get_slack_error_code(err)
            if err_type in _SKIPPED_REACTION_ERRORS:
                logger.info(f"Skipped Slack reaction {action.value}: {err_type}")
                return
            if self.tracking:
                self.tracking.record_internal_exception(err)
            logger.warning(f"Failed to {action.value} Slack reaction: {err_type}")
        except (
            SlackClientError,
            OSError,
            HTTPException,
            json.JSONDecodeError,
            # The SDK raises AttributeError when the response JSON is not an object.
            AttributeError,
        ) as err:
            if self.tracking:
                self.tracking.record_internal_exception(err)
            logger.warning(
                f"Failed to {action.value} Slack reaction: {type(err).__name__}"
            )

    @sleep_and_retry
    @limits(calls=1, period=ONE_SECOND)
    def _send_message(
        self,
        destination: Channel,
        formatted_message: FormattedBlockKitMessage,
        thread_ts: Optional[str] = None,
        reply_broadcast: bool = False,
        join_if_not_in_channel: bool = True,
    ) -> MessageSendResult[SlackWebMessageContext]:
        try:
            response = self.client.chat_postMessage(
                channel=destination,
                blocks=json.dumps(formatted_message.blocks),
                attachments=json.dumps(formatted_message.attachments),
                thread_ts=thread_ts,
                unfurl_links=False,
                reply_broadcast=reply_broadcast,
            )
        except SlackApiError as e:
            if join_if_not_in_channel and e.response.data["error"] == "not_in_channel":
                self._join_channel(destination, not_in_channel_err=e)
                return self._send_message(
                    destination,
                    formatted_message,
                    thread_ts,
                    reply_broadcast,
                    join_if_not_in_channel=False,
                )
            self._handle_send_err(e, destination)

        return MessageSendResult(
            message_context=SlackWebMessageContext(
                id=response["ts"], channel=response["channel"]
            ),
            timestamp=response["ts"],
            message_format="block_kit",
        )

    def _handle_send_err(self, err: SlackApiError, channel_name: str) -> NoReturn:
        if self.tracking:
            self.tracking.record_internal_exception(err)
        err_type = err.response.data["error"]
        if err_type == "channel_not_found":
            raise MessagingIntegrationDestinationNotFoundError(
                f"Channel {channel_name} was not found by the Elementary app. Please add the app to the channel."
            ) from err
        if err_type == "is_archived":
            raise MessagingIntegrationDestinationNotFoundError(
                f"Channel {channel_name} is archived. Please unarchive the channel or remove it from the alert settings."
            ) from err
        raise MessagingIntegrationError(
            f"Failed to send a message to channel - {channel_name} ({err_type})"
        ) from err

    @sleep_and_retry
    @limits(calls=20, period=ONE_MINUTE)
    def _iter_channels(
        self,
        cursor: Optional[str] = None,
        only_public: bool = False,
        timeout: float = 300.0,
    ) -> Iterator[dict]:
        if timeout <= 0:
            raise MessagingIntegrationError("Channel iteration timed out")

        call_start = time.time()
        response = self.client.conversations_list(
            cursor=cursor,
            types="public_channel" if only_public else "public_channel,private_channel",
            exclude_archived=True,
            limit=1000,
        )
        call_duration = time.time() - call_start

        channels = response["channels"]
        yield from channels
        response_metadata = response.get("response_metadata") or {}
        next_cursor = response_metadata.get("next_cursor")
        if next_cursor:
            if not isinstance(next_cursor, str):
                raise ValueError("Next cursor is not a string")
            timeout_left = timeout - call_duration
            yield from self._iter_channels(next_cursor, only_public, timeout_left)

    def _get_channel_id(self, channel_name: str, only_public: bool = False) -> str:
        for channel in self._iter_channels(only_public=only_public):
            if channel["name"] == channel_name:
                return channel["id"]
        raise MessagingIntegrationDestinationNotFoundError(
            f"Channel {channel_name} not found"
        )

    def _join_channel(
        self, destination: Channel, not_in_channel_err: SlackApiError
    ) -> None:
        logger.info(
            f'Elementary app is not in the channel "{destination}". Attempting to join.'
        )
        if PUBLIC_CHANNEL_ID_PATTERN.fullmatch(destination):
            channel_id = destination
        else:
            try:
                channel_id = self._get_channel_id(destination, only_public=True)
            except MessagingIntegrationDestinationNotFoundError:
                raise MessagingIntegrationDestinationNotFoundError(
                    f"Channel {destination} is not a public channel the Elementary app can join. Please add the app to the channel."
                ) from not_in_channel_err
        try:
            self.client.conversations_join(channel=channel_id)
        except SlackApiError as e:
            if self.tracking:
                self.tracking.record_internal_exception(e)
            raise MessagingIntegrationError(
                f"Failed to join channel {destination} ({e.response.data['error']})"
            ) from e
        logger.info(f"Joined channel {destination}")

    def resolve_user_id(self, user: str) -> Optional[str]:
        if user.startswith("@"):
            return self.get_user_id_from_handle(user[1:])
        if "@" in user:
            return self.get_user_id_from_email(user)
        return self.get_user_id_from_handle(user)

    def get_user_id_from_handle(self, handle: str) -> Optional[str]:
        if self._handle_to_user_id_cache is None:
            self._handle_to_user_id_cache = self._build_handle_to_user_id_map()
        resolved = self._handle_to_user_id_cache.get(handle.lower())
        if resolved is None:
            resolved = self._get_usergroup_id_from_handle(handle)
        if resolved is None:
            logger.warning(f'Failed to resolve handle "{handle}" - not found')
        return resolved

    def _get_usergroup_id_from_handle(self, handle: str) -> Optional[str]:
        if self._handle_to_usergroup_id_cache is None:
            self._handle_to_usergroup_id_cache = (
                self._build_handle_to_usergroup_id_map()
            )
        return self._handle_to_usergroup_id_cache.get(handle.lower())

    def _build_handle_to_usergroup_id_map(self) -> Dict[str, str]:
        handle_to_usergroup_id: Dict[str, str] = {}
        # Never block an alert on mention resolution. Cache the result, including
        # an empty map, so a failing workspace isn't re-listed per mention.
        try:
            response = self.client.usergroups_list()
            for group in response.get("usergroups") or []:
                group_handle = group.get("handle")
                if not group_handle:
                    continue
                handle_to_usergroup_id.setdefault(group_handle.lower(), group["id"])
        except Exception as err:
            if self.tracking:
                self.tracking.record_internal_exception(err)
            logger.error(f"Unable to list Slack user groups: {err}.")
        return handle_to_usergroup_id

    def _build_handle_to_user_id_map(self) -> Dict[str, str]:
        members: List[dict] = []
        guests: List[dict] = []
        # Never block an alert on mention resolution. On failure, the users listed
        # so far are still cached so a failing workspace isn't re-crawled per mention.
        try:
            for user in self._iter_users():
                if user.get("deleted") or user.get("is_bot"):
                    continue
                if user.get("is_restricted") or user.get("is_ultra_restricted"):
                    guests.append(user)
                else:
                    members.append(user)
        except Exception as err:
            if self.tracking:
                self.tracking.record_internal_exception(err)
            logger.error(f"Unable to list Slack users: {err}.")

        email_prefix_to_user_id: Dict[str, str] = {}
        username_to_user_id: Dict[str, str] = {}
        for user in members + guests:
            email = (user.get("profile") or {}).get("email")
            if email:
                email_prefix = email.split("@")[0].lower()
                email_prefix_to_user_id.setdefault(email_prefix, user["id"])
            display_name = (user.get("profile") or {}).get("display_name")
            if display_name:
                username_to_user_id.setdefault(display_name.lower(), user["id"])
        if (members or guests) and not email_prefix_to_user_id:
            logger.warning(
                "No Slack user emails are visible, so @<email prefix> mentions can't "
                "be resolved. Make sure the Slack app has the users:read.email scope."
            )
        return {**username_to_user_id, **email_prefix_to_user_id}

    def _iter_users(self) -> Iterator[dict]:
        cursor: Optional[str] = None
        while True:
            response = self._list_users_page(cursor)
            yield from response["members"]
            next_cursor = (response.get("response_metadata") or {}).get("next_cursor")
            if not next_cursor:
                return
            if not isinstance(next_cursor, str):
                raise ValueError("Next cursor is not a string")
            if next_cursor == cursor:
                raise ValueError("Next cursor did not advance")
            cursor = next_cursor

    def _request_users_page(self, cursor: Optional[str]) -> Any:
        return self.client.users_list(cursor=cursor, limit=200)

    @sleep_and_retry
    @limits(calls=50, period=ONE_MINUTE)
    def get_user_id_from_email(self, email: str) -> Optional[str]:
        if email in self._email_to_user_id_cache:
            return self._email_to_user_id_cache[email]
        try:
            user_id = self.client.users_lookupByEmail(email=email)["user"]["id"]
            self._email_to_user_id_cache[email] = user_id
            return user_id
        except SlackApiError as err:
            if err.response.data["error"] != "users_not_found":
                logger.error(f"Unable to get Slack user ID from email: {err}.")
            return None


def _get_slack_error_code(err: SlackApiError) -> Optional[str]:
    # Non-JSON error bodies (e.g. a proxy's HTML 502) come back as a plain dict.
    data = getattr(err.response, "data", err.response)
    if not isinstance(data, dict):
        return None
    error = data.get("error")
    return error if isinstance(error, str) else None
