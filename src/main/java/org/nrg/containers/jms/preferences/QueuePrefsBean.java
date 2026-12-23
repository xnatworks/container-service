package org.nrg.containers.jms.preferences;

import lombok.extern.slf4j.Slf4j;
import org.nrg.containers.config.ContainersConfig;
import org.nrg.framework.configuration.ConfigPaths;
import org.nrg.framework.services.NrgEventServiceI;
import org.nrg.framework.utilities.OrderedProperties;
import org.nrg.prefs.annotations.NrgPreference;
import org.nrg.prefs.annotations.NrgPreferenceBean;
import org.nrg.prefs.beans.AbstractPreferenceBean;
import org.nrg.prefs.exceptions.InvalidPreferenceName;
import org.nrg.prefs.services.NrgPreferenceService;
import org.nrg.xdat.preferences.EventTriggeringAbstractPreferenceBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jms.config.JmsListenerEndpointRegistry;

import java.util.Map;

@Slf4j
@NrgPreferenceBean(toolId = "jms-queue",
        toolName = "JMS Queue Preferences",
        description = "Concurrency preferences for Container Service JMS Queues")
public class QueuePrefsBean extends EventTriggeringAbstractPreferenceBean {

    public static final String minFinalizingPrefName = "concurrencyMinFinalizingQueue";
    public static final String maxFinalizingPrefName = "concurrencyMaxFinalizingQueue";
    public static final String minStagingPrefName = "concurrencyMinStagingQueue";
    public static final String maxStagingPrefName = "concurrencyMaxStagingQueue";

    @Autowired
    public QueuePrefsBean(final NrgPreferenceService preferenceService,
                          final NrgEventServiceI eventService,
                          final ConfigPaths configPaths,
                          final OrderedProperties initPrefs) {
        super(preferenceService, eventService, configPaths, initPrefs);
    }

    @NrgPreference(defaultValue = ContainersConfig.QUEUE_MIN_CONCURRENCY_DFLT)
    public Integer getConcurrencyMinFinalizingQueue() {
        return getIntegerValue(minFinalizingPrefName);
    }

    public void setConcurrencyMinFinalizingQueue(Integer value) throws InvalidPreferenceName {
        setIntegerValue(value, minFinalizingPrefName);
    }

    @NrgPreference(defaultValue = ContainersConfig.QUEUE_MAX_CONCURRENCY_DFLT)
    public Integer getConcurrencyMaxFinalizingQueue() {
        return getIntegerValue(maxFinalizingPrefName);
    }

    public void setConcurrencyMaxFinalizingQueue(Integer value) throws InvalidPreferenceName {
        setIntegerValue(value, maxFinalizingPrefName);
    }


    @NrgPreference(defaultValue = ContainersConfig.QUEUE_MIN_CONCURRENCY_DFLT)
    public Integer getConcurrencyMinStagingQueue() {
        return getIntegerValue(minStagingPrefName);
    }

    public void setConcurrencyMinStagingQueue(Integer value) throws InvalidPreferenceName {
        setIntegerValue(value, minStagingPrefName);
    }

    @NrgPreference(defaultValue = ContainersConfig.QUEUE_MAX_CONCURRENCY_DFLT)
    public Integer getConcurrencyMaxStagingQueue() {
        return getIntegerValue(maxStagingPrefName);
    }

    public void setConcurrencyMaxStagingQueue(Integer value) throws InvalidPreferenceName {
        setIntegerValue(value, maxStagingPrefName);
    }

    /**
     * Sets a batch of queue preferences after checking that every queue they change would still have a valid
     * concurrency range. A queue that isn't in the request is not checked. The range is checked using the submitted values merged with the stored ones, so a request may
     * change only the minimum, only the maximum, or both at once. Nothing is written if a check fails.
     *
     * @param preferences The preferences to set, as submitted.
     *
     * @throws IllegalArgumentException If a concurrency value is not a positive integer, or the minimum concurrency of a
     *                                  queue would be greater than its maximum.
     * @throws InvalidPreferenceName    If a preference name is not known.
     */
    public synchronized void setConcurrencyPreferences(final Map<String, String> preferences) throws InvalidPreferenceName {
        if (preferences.containsKey(minStagingPrefName) || preferences.containsKey(maxStagingPrefName)) {
            validateConcurrencyRange(preferences, "staging", minStagingPrefName, getConcurrencyMinStagingQueue(),
                                     maxStagingPrefName, getConcurrencyMaxStagingQueue());
        }
        if (preferences.containsKey(minFinalizingPrefName) || preferences.containsKey(maxFinalizingPrefName)) {
            validateConcurrencyRange(preferences, "finalizing", minFinalizingPrefName, getConcurrencyMinFinalizingQueue(),
                                     maxFinalizingPrefName, getConcurrencyMaxFinalizingQueue());
        }
        setBatch(preferences);
    }

    private static void validateConcurrencyRange(final Map<String, String> preferences, final String queue,
                                                 final String minPrefName, final Integer storedMin,
                                                 final String maxPrefName, final Integer storedMax) {
        final int min = effectiveConcurrency(preferences, minPrefName, storedMin);
        final int max = effectiveConcurrency(preferences, maxPrefName, storedMax);
        if (min > max) {
            throw new IllegalArgumentException("Invalid concurrency values for the " + queue + " queue: the minimum ("
                                               + min + ") must be less than or equal to the maximum (" + max + ").");
        }
    }

    private static int effectiveConcurrency(final Map<String, String> preferences, final String prefName,
                                            final Integer storedValue) {
        if (!preferences.containsKey(prefName)) {
            return storedValue;
        }
        final String submitted = preferences.get(prefName);
        final int value;
        try {
            value = Integer.parseInt(submitted == null ? "" : submitted.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid value for " + prefName + ": \"" + submitted
                                               + "\" is not an integer.");
        }
        if (value < 1) {
            throw new IllegalArgumentException("Invalid value for " + prefName + ": " + value
                                               + " must be greater than 0.");
        }
        return value;
    }
}
