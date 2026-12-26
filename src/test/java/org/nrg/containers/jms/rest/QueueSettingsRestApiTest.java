package org.nrg.containers.jms.rest;

import org.junit.Before;
import org.junit.Test;
import org.nrg.action.ClientException;
import org.nrg.containers.jms.preferences.QueuePrefsBean;
import org.nrg.xdat.security.services.RoleHolder;
import org.nrg.xdat.security.services.UserManagementServiceI;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class QueueSettingsRestApiTest {
    private final QueuePrefsBean prefs = mock(QueuePrefsBean.class);
    private final QueueSettingsRestApi api = new QueueSettingsRestApi(prefs, mock(UserManagementServiceI.class), mock(RoleHolder.class));

    @Before
    public void currentLimits() {
        when(prefs.getConcurrencyMinStagingQueue()).thenReturn(10);
        when(prefs.getConcurrencyMaxStagingQueue()).thenReturn(20);
        when(prefs.getConcurrencyMinFinalizingQueue()).thenReturn(10);
        when(prefs.getConcurrencyMaxFinalizingQueue()).thenReturn(20);
    }

    @Test
    public void savesValidLimits() throws Exception {
        assertSaved("concurrencyMinStagingQueue", "5", "concurrencyMaxStagingQueue", "30");
        assertSaved("concurrencyMinStagingQueue", "7", "concurrencyMaxStagingQueue", "7");
        assertSaved("concurrencyMaxFinalizingQueue", "15");
    }

    @Test
    public void refusesMinAboveMax() throws Exception {
        assertRefused("concurrencyMinStagingQueue", "21", "concurrencyMaxStagingQueue", "20");
        assertRefused("concurrencyMinFinalizingQueue", "21", "concurrencyMaxFinalizingQueue", "20");
    }

    @Test
    public void comparesSingleLimitWithCurrentValue() throws Exception {
        assertRefused("concurrencyMinStagingQueue", "21");
        assertRefused("concurrencyMaxFinalizingQueue", "9");
    }

    @Test
    public void refusesValuesThatAreNotPositiveNumbers() throws Exception {
        assertRefused("concurrencyMinStagingQueue", "0");
        assertRefused("concurrencyMaxStagingQueue", "9999999999");
        assertRefused("concurrencyMaxStagingQueue", "many");
    }

    private void assertSaved(final String... pairs) throws Exception {
        final Map<String, String> settings = settings(pairs);
        api.setQueueSettings(settings);
        verify(prefs).setBatch(settings);
    }

    private void assertRefused(final String... pairs) throws Exception {
        assertThrows(ClientException.class, () -> api.setQueueSettings(settings(pairs)));
        verify(prefs, never()).setBatch(any());
    }

    private static Map<String, String> settings(final String... pairs) {
        final Map<String, String> settings = new HashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            settings.put(pairs[i], pairs[i + 1]);
        }
        return settings;
    }
}
