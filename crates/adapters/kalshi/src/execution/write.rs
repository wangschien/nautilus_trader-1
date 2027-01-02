// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::sync::Arc;

use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    custom_data,
    data::{CustomData, CustomDataTrait, DataType},
    identifiers::{ClientOrderId, InstrumentId, StrategyId},
    orders::{Order, OrderAny},
};

/// A single Kalshi order write entered or left the adapter's transport task.
/// The notice carries no information about the order's venue status.
#[custom_data]
pub struct KalshiOrderWrite {
    /// Instrument of the order being written.
    pub instrument_id: InstrumentId,
    /// Strategy that owns the command.
    pub strategy_id: StrategyId,
    /// Client order affected by the command.
    pub client_order_id: ClientOrderId,
    /// Identifier of the specific write command.
    pub command_id: UUID4,
    /// Whether the task has finished. False announces a queued or active write.
    pub finished: bool,
    /// Timestamp of the transport notice.
    pub ts_event: UnixNanos,
    /// Timestamp when the notice was created.
    pub ts_init: UnixNanos,
}

impl KalshiOrderWrite {
    /// Data type for subscriptions to the execution notice topic.
    #[must_use]
    pub fn data_type() -> DataType {
        DataType::new(Self::type_name_static(), None, None)
    }
}

pub(super) struct OrderWrite {
    emitter: ExecutionEventEmitter,
    notice: KalshiOrderWrite,
}

impl OrderWrite {
    pub(super) fn start(
        order: &OrderAny,
        command_id: UUID4,
        emitter: &ExecutionEventEmitter,
    ) -> Self {
        let now = get_atomic_clock_realtime().get_time_ns();
        let notice = KalshiOrderWrite::new(
            order.instrument_id(),
            order.strategy_id(),
            order.client_order_id(),
            command_id,
            false,
            now,
            now,
        );
        emitter.send_custom_data(CustomData::from_arc(Arc::new(notice.clone())));
        Self {
            emitter: emitter.clone(),
            notice,
        }
    }

    pub(super) async fn track(self, future: impl Future<Output = ()>) {
        future.await;
    }
}

impl Drop for OrderWrite {
    fn drop(&mut self) {
        let now = get_atomic_clock_realtime().get_time_ns();
        self.notice.finished = true;
        self.notice.ts_event = now;
        self.notice.ts_init = now;
        self.emitter
            .send_custom_data(CustomData::from_arc(Arc::new(self.notice.clone())));
    }
}
