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
    /**
     * Waiting for its next fire time
     */
    WAITING("waiting_triggers", Trigger.TriggerState.NORMAL),
    /**
     * Paused, by itself or with its group
     */
    PAUSED("paused_triggers", Trigger.TriggerState.PAUSED),
    /**
     * Waiting until its job, which disallows concurrent execution, finishes running
     */
    BLOCKED("blocked_triggers", Trigger.TriggerState.BLOCKED),
    /**
     * Paused, and waiting until its job finishes running
     */
    PAUSED_BLOCKED("paused_blocked_triggers", Trigger.TriggerState.PAUSED),
    /**
     * Acquired by a scheduler, to fire
     */
    ACQUIRED("acquired_triggers", Trigger.TriggerState.NORMAL),
    /**
     * Complete: it will fire no more
     */
    COMPLETED("completed_triggers", Trigger.TriggerState.COMPLETE),
    /**
     * In error: the scheduler can't fire it
     */
    ERROR("error_triggers", Trigger.TriggerState.ERROR);

    private final String key;

    private final Trigger.TriggerState triggerState;

    RedisTriggerState(String key, Trigger.TriggerState triggerState) {
        this.key = key;
        this.triggerState = triggerState;
    }

    /**
     * Gives the name of the sorted set of the triggers in this state, before the store's prefix.
     * @return the set's name
     */
    public String getKey() {
        return key;
    }

    /**
     * Gives this state as Quartz sees it.
     * @return the Quartz trigger state
     */
    public Trigger.TriggerState getTriggerState() {
        return triggerState;
    }

    /**
     * Gives the state whose set of triggers has the given name.
     * @param key the set's name, as {@link #getKey()} gives it
     * @return the state, or null if there's none
     */
    public static RedisTriggerState toState(String key){
        for (RedisTriggerState state : RedisTriggerState.values()) {
            if(state.getKey().equals(key)){
                return state;
            }
        }
        return null;
    }
}
