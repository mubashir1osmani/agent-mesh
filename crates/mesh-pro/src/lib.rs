mod entitlement;
mod error;
mod http;
mod protocol;
mod relay_client;

pub use entitlement::{
    Credentials, DEFAULT_API_BASE, Status, Store, logged_in, logout, pro_enabled, refresh_pro,
    upgrade_message,
};
pub use error::AccountError;
pub use http::ApiClient;
pub use protocol::{
    AckBody, AllowBody, AllowList, BoardDelivery, BoardMember, BoardNote, BoardSession, BoardTask,
    BoardView, DEFAULT_CACHE_TTL_SECONDS, DevicePoll, DeviceStart, DeviceTokenBody, Entitlement,
    PeerNode, PeersResponse, PollBody, PollResponse, Receipt, ReceiptQuery, ReceiptsResponse,
    RegisterBody, RegisteredNode, RelayMessage, SendAck, SendBody, SurfaceBody, TeamCreateBody,
    TeamInviteBody, TeamMember, TeamState, parse_remote_target, remote_target_id,
};
pub use relay_client::{RelayClient, TaskFields};
