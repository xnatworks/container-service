package org.nrg.containers.model;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.nrg.containers.config.DockerServerEntityTestConfig;
import org.nrg.containers.model.server.docker.Backend;
import org.nrg.containers.model.server.docker.DockerServerBase.DockerServer;
import org.nrg.containers.services.DockerServerEntityService;
import org.nrg.containers.services.DockerServerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Date;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;

/**
 * The status updater stores its check time on the host every ten seconds. An admin can replace the host at the same
 * moment. The tests commit for real, since the two run in transactions of their own, so this class is not
 * transactional and cleans up after itself.
 */
@RunWith(SpringJUnit4ClassRunner.class)
@ContextConfiguration(classes = DockerServerEntityTestConfig.class)
public class DockerServerCheckTimeTest {
    private static final String ENABLED_NAMES = "SELECT name FROM xhbm_docker_server_entity WHERE enabled = TRUE";

    @Autowired private DockerServerService dockerServerService;
    @Autowired private DockerServerEntityService dockerServerEntityService;
    @Autowired private TransactionTemplate transactionTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    private final ExecutorService updater = Executors.newSingleThreadExecutor();
    private DockerServer oldHost;

    @Before
    public void setUp() throws Exception {
        deleteAll();
        dockerServerService.setServer(host("old"));
        oldHost = dockerServerService.getServer();
    }

    @After
    public void tearDown() {
        updater.shutdownNow();
        deleteAll();
    }

    @Test
    public void theCheckTimeIsStored() throws Exception {
        final Date now = new Date();
        storeCheckTime(now);
        assertThat(dockerServerService.getServer().lastEventCheckTime().getTime(), is(now.getTime()));
        assertThat(enabledHosts(), contains("old"));
    }

    @Test
    public void aHostReplacedDuringTheCheckStaysReplaced() throws Exception {
        final Future<?> check = transactionTemplate.execute(status -> {
            try {
                dockerServerService.setServer(host("new"));
                dockerServerEntityService.flush();
                // The replacement is written but not committed: the updater still sees the old host as enabled.
                final Future<?> running = updater.submit(() -> {
                    storeCheckTime(new Date());
                    return null;
                });
                try {
                    running.get(500, TimeUnit.MILLISECONDS);
                } catch (TimeoutException expected) {
                    // It waits for the lock on the old host's row, until this transaction commits.
                }
                return running;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        check.get(30, TimeUnit.SECONDS);

        assertThat(enabledHosts(), contains("new"));
        assertThat(dockerServerService.getServer().name(), is("new"));
    }

    @Test
    public void aHostReplacedBeforeTheCheckEndsIsLeftAlone() throws Exception {
        dockerServerService.setServer(host("new"));
        final Date before = dockerServerService.getServer().lastEventCheckTime();
        storeCheckTime(new Date());
        assertThat(enabledHosts(), contains("new"));
        assertThat(dockerServerService.getServer().lastEventCheckTime(), is(before));
    }

    private void storeCheckTime(final Date now) throws Exception {
        dockerServerService.updateLastEventCheckTime(oldHost, now);
    }

    private List<String> enabledHosts() {
        return jdbcTemplate.queryForList(ENABLED_NAMES, String.class);
    }

    private void deleteAll() {
        jdbcTemplate.update("DELETE FROM xhbm_docker_server_entity");
    }

    private static DockerServer host(final String name) {
        return DockerServer.builder().backend(Backend.DOCKER).host("unix:///var/run/docker.sock").name(name).build();
    }
}
