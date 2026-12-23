package org.nrg.containers.jms.rest;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.nrg.containers.jms.preferences.QueuePrefsBean;
import org.nrg.containers.model.xnat.FakePrefsService;
import org.nrg.framework.configuration.ConfigPaths;
import org.nrg.framework.services.NrgEventServiceI;
import org.nrg.framework.utilities.OrderedProperties;
import org.nrg.xapi.exceptions.XapiException;
import org.nrg.xdat.security.services.RoleHolder;
import org.nrg.xdat.security.services.UserManagementServiceI;
import org.springframework.http.HttpStatus;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.nrg.containers.jms.preferences.QueuePrefsBean.maxFinalizingPrefName;
import static org.nrg.containers.jms.preferences.QueuePrefsBean.maxStagingPrefName;
import static org.nrg.containers.jms.preferences.QueuePrefsBean.minFinalizingPrefName;
import static org.nrg.containers.jms.preferences.QueuePrefsBean.minStagingPrefName;

public class QueueSettingsRestApiTest {
    private static final String TOOL_ID = "jms-queue";

    private QueuePrefsBean queuePrefsBean;
    private QueueSettingsRestApi api;

    @BeforeEach
    public void setUp() {
        final Map<String, Object> stored = new HashMap<>();
        stored.put(minStagingPrefName, 10);
        stored.put(maxStagingPrefName, 20);
        stored.put(minFinalizingPrefName, 10);
        stored.put(maxFinalizingPrefName, 20);
        queuePrefsBean = new QueuePrefsBean(new FakePrefsService(TOOL_ID, stored),
                                            Mockito.mock(NrgEventServiceI.class),
                                            Mockito.mock(ConfigPaths.class),
                                            Mockito.mock(OrderedProperties.class));
        api = new QueueSettingsRestApi(queuePrefsBean, Mockito.mock(UserManagementServiceI.class),
                                       Mockito.mock(RoleHolder.class));
    }

    @Test
    public void rejectsMinGreaterThanMaxForStaging() {
        final XapiException e = assertThrows(XapiException.class,
                                               () -> api.setQueueSettings(prefs(minStagingPrefName, "21", maxStagingPrefName, "20")));
        assertThat(e.getStatus(), is(HttpStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("staging queue"));
        assertThat(e.getMessage(), containsString("minimum (21)"));
        assertThat(e.getMessage(), containsString("maximum (20)"));
        assertUnchanged();
    }

    @Test
    public void rejectsMinGreaterThanMaxForFinalizing() {
        final XapiException e = assertThrows(XapiException.class,
                                               () -> api.setQueueSettings(prefs(minFinalizingPrefName, "21", maxFinalizingPrefName, "20")));
        assertThat(e.getMessage(), containsString("finalizing queue"));
        assertUnchanged();
    }

    @Test
    public void rejectsMinAboveStoredMax() {
        assertThrows(XapiException.class, () -> api.setQueueSettings(prefs(minStagingPrefName, "21")));
        assertUnchanged();
    }

    @Test
    public void rejectsMaxBelowStoredMin() {
        assertThrows(XapiException.class, () -> api.setQueueSettings(prefs(maxFinalizingPrefName, "9")));
        assertUnchanged();
    }

    @Test
    public void writesNothingWhenOneQueueOfTheRequestIsInvalid() {
        final Map<String, String> request = prefs(minStagingPrefName, "5", maxStagingPrefName, "6");
        request.put(minFinalizingPrefName, "30");
        request.put(maxFinalizingPrefName, "25");
        assertThrows(XapiException.class, () -> api.setQueueSettings(request));
        assertUnchanged();
    }

    @Test
    public void rejectsNonIntegerAndNonPositiveValues() {
        assertThrows(XapiException.class, () -> api.setQueueSettings(prefs(minStagingPrefName, "abc")));
        assertThrows(XapiException.class, () -> api.setQueueSettings(prefs(minStagingPrefName, "0")));
        assertThrows(XapiException.class, () -> api.setQueueSettings(prefs(maxStagingPrefName, "-1")));
        assertUnchanged();
    }

    @Test
    public void acceptsEqualMinAndMax() throws Exception {
        api.setQueueSettings(prefs(minStagingPrefName, "20"));
        api.setQueueSettings(prefs(minFinalizingPrefName, "7", maxFinalizingPrefName, "7"));
        assertThat(queuePrefsBean.getConcurrencyMinStagingQueue(), is(20));
        assertThat(queuePrefsBean.getConcurrencyMaxStagingQueue(), is(20));
        assertThat(queuePrefsBean.getConcurrencyMinFinalizingQueue(), is(7));
        assertThat(queuePrefsBean.getConcurrencyMaxFinalizingQueue(), is(7));
    }

    @Test
    public void acceptsSimultaneousChangeThatIsOnlyValidTogether() throws Exception {
        // Raising min above the stored max is valid when max is raised in the same request.
        api.setQueueSettings(prefs(minStagingPrefName, "30", maxStagingPrefName, "40"));
        // Lowering max below the stored min is valid when min is lowered in the same request.
        api.setQueueSettings(prefs(minFinalizingPrefName, "2", maxFinalizingPrefName, "5"));
        assertThat(queuePrefsBean.getConcurrencyMinStagingQueue(), is(30));
        assertThat(queuePrefsBean.getConcurrencyMaxStagingQueue(), is(40));
        assertThat(queuePrefsBean.getConcurrencyMinFinalizingQueue(), is(2));
        assertThat(queuePrefsBean.getConcurrencyMaxFinalizingQueue(), is(5));
    }

    @Test
    public void acceptsAPartialValidChange() throws Exception {
        api.setQueueSettings(prefs(maxStagingPrefName, " 15 "));
        assertThat(queuePrefsBean.getConcurrencyMinStagingQueue(), is(10));
        assertThat(queuePrefsBean.getConcurrencyMaxStagingQueue(), is(15));
        assertThat(queuePrefsBean.getConcurrencyMinFinalizingQueue(), is(10));
        assertThat(queuePrefsBean.getConcurrencyMaxFinalizingQueue(), is(20));
    }

    @Test
    public void anInvalidStoredRangeOnOneQueueDoesNotBlockTheOther() throws Exception {
        queuePrefsBean.setConcurrencyMinStagingQueue(21);
        api.setQueueSettings(prefs(maxFinalizingPrefName, "25"));
        assertThat(queuePrefsBean.getConcurrencyMaxFinalizingQueue(), is(25));
        assertThrows(XapiException.class, () -> api.setQueueSettings(prefs(minStagingPrefName, "22")));
        api.setQueueSettings(prefs(minStagingPrefName, "10"));
        assertThat(queuePrefsBean.getConcurrencyMinStagingQueue(), is(10));
    }

    private void assertUnchanged() {
        assertThat(queuePrefsBean.getConcurrencyMinStagingQueue(), is(10));
        assertThat(queuePrefsBean.getConcurrencyMaxStagingQueue(), is(20));
        assertThat(queuePrefsBean.getConcurrencyMinFinalizingQueue(), is(10));
        assertThat(queuePrefsBean.getConcurrencyMaxFinalizingQueue(), is(20));
    }

    private static Map<String, String> prefs(final String... keysAndValues) {
        final Map<String, String> map = new HashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            map.put(keysAndValues[i], keysAndValues[i + 1]);
        }
        return map;
    }
}
