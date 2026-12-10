/**
 * Copyright (C) 2014 Joe Linn
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package net.joelinn.quartz.jobstore;

import org.quartz.Trigger;

/**
 * Joe Linn
 * 7/15/2014
 */
public enum RedisTriggerState {
    WAITING("waiting_triggers", Trigger.TriggerState.NORMAL),
    PAUSED("paused_triggers", Trigger.TriggerState.PAUSED),
    BLOCKED("blocked_triggers", Trigger.TriggerState.BLOCKED),
    PAUSED_BLOCKED("paused_blocked_triggers", Trigger.TriggerState.PAUSED),
    ACQUIRED("acquired_triggers", Trigger.TriggerState.NORMAL),
    COMPLETED("completed_triggers", Trigger.TriggerState.COMPLETE),
    ERROR("error_triggers", Trigger.TriggerState.ERROR);

    private final String key;

    private final Trigger.TriggerState triggerState;

    RedisTriggerState(String key, Trigger.TriggerState triggerState) {
        this.key = key;
        this.triggerState = triggerState;
    }

    public String getKey() {
        return key;
    }

    public Trigger.TriggerState getTriggerState() {
        return triggerState;
    }

    public static RedisTriggerState toState(String key){
        for (RedisTriggerState state : RedisTriggerState.values()) {
            if(state.getKey().equals(key)){
                return state;
            }
        }
        return null;
    }
}
