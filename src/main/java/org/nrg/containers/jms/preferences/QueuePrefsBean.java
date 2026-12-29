package org.nrg.containers.jms.preferences;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

@Slf4j
@NrgPreferenceBean(toolId = "jms-queue",
        toolName = "JMS Queue Preferences",
        description = "Concurrency preferences for Container Service JMS Queues")
public class QueuePrefsBean extends EventTriggeringAbstractPreferenceBean {

    public static final String minFinalizingPrefName = "concurrencyMinFinalizingQueue";
    public static final String maxFinalizingPrefName = "concurrencyMaxFinalizingQueue";
    public static final String minStagingPrefName = "concurrencyMinStagingQueue";
    public static final String maxStagingPrefName = "concurrencyMaxStagingQueue";

    private static final Set<String> PREFERENCE_NAMES = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
            minFinalizingPrefName, maxFinalizingPrefName, minStagingPrefName, maxStagingPrefName)));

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
     * Sets a batch of queue preferences after checking the names, and that every queue the batch changes would have a
     * valid concurrency range. The submitted values are merged with the stored ones, so a request may change only the
     * minimum, only the maximum, or both at once. A queue that isn't in the request is not checked, and a stored value
     * the request replaces is not read, so an unusable one can be repaired. Nothing is written if a check fails.
     *
     * @param preferences The preferences to set, as submitted.
     *
     * @throws IllegalArgumentException If a preference name is not known, a resulting concurrency value of a changed
     *                                  queue is not a positive integer, or its minimum would be greater than its maximum.
     * @throws InvalidPreferenceName    If the preference service refuses a name when the values are stored.
     */
    public synchronized void setConcurrencyPreferences(final Map<String, String> preferences) throws InvalidPreferenceName {
        for (final String name : preferences.keySet()) {
            if (!PREFERENCE_NAMES.contains(name)) {
                throw new IllegalArgumentException("Unknown queue preference: " + name);
            }
        }
        validateConcurrencyRange(preferences, "staging", minStagingPrefName, this::getConcurrencyMinStagingQueue,
                                 maxStagingPrefName, this::getConcurrencyMaxStagingQueue);
        validateConcurrencyRange(preferences, "finalizing", minFinalizingPrefName, this::getConcurrencyMinFinalizingQueue,
                                 maxFinalizingPrefName, this::getConcurrencyMaxFinalizingQueue);
        setBatch(preferences);
    }

    private static void validateConcurrencyRange(final Map<String, String> preferences, final String queue,
                                                 final String minPrefName, final Supplier<Integer> storedMin,
                                                 final String maxPrefName, final Supplier<Integer> storedMax) {
        if (!preferences.containsKey(minPrefName) && !preferences.containsKey(maxPrefName)) {
            return;
        }
        final int min = effectiveConcurrency(preferences, minPrefName, storedMin);
        final int max = effectiveConcurrency(preferences, maxPrefName, storedMax);
        if (min > max) {
            throw new IllegalArgumentException("Invalid concurrency values for the " + queue + " queue: the minimum ("
                                               + min + ") must be less than or equal to the maximum (" + max + ").");
        }
    }

    private static int effectiveConcurrency(final Map<String, String> preferences, final String prefName,
                                            final Supplier<Integer> storedValue) {
        return preferences.containsKey(prefName) ? submittedConcurrency(prefName, preferences.get(prefName))
                                                 : storedConcurrency(prefName, storedValue);
    }

    private static int submittedConcurrency(final String prefName, final String submitted) {
        if (StringUtils.isBlank(submitted)) {
            throw new IllegalArgumentException("A value is required for " + prefName + ".");
        }
        final int value;
        try {
            value = Integer.parseInt(submitted.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("The value for " + prefName + " must be a whole number between 1 and "
                                               + Integer.MAX_VALUE + ".");
        }
        if (value < 1) {
            throw new IllegalArgumentException("The value for " + prefName + " must be greater than 0.");
        }
        return value;
    }

    private static int storedConcurrency(final String prefName, final Supplier<Integer> storedValue) {
        Integer value;
        try {
            value = storedValue.get();
        } catch (NumberFormatException e) {
            value = null;
        }
        if (value == null || value < 1) {
            throw new IllegalArgumentException("The stored value for " + prefName
                                               + " is missing or not valid. Submit a value for it too.");
        }
        return value;
    }
}
