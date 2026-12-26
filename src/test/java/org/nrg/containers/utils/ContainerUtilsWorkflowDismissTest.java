package org.nrg.containers.utils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.nrg.xdat.security.helpers.Users;
import org.nrg.xft.event.persist.PersistentWorkflowI;
import org.nrg.xft.security.UserI;
import org.nrg.xnat.utils.WorkflowUtils;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A user's dismissal of a failed workflow must survive the container service finalizing the workflow's container,
 * for example when a user dismisses a terminated container's workflow just before its finalization saves "Failed".
 */
class ContainerUtilsWorkflowDismissTest {
    private static final int WORKFLOW_ID = 42;
    private static final String KILLED = "Failed (Killed)";
    private static final String NON_ZERO = "Non-zero exit code";

    private MockedStatic<WorkflowUtils> workflowUtils;
    private MockedStatic<Users> users;
    private UserI admin;

    @BeforeEach
    void openMocks() {
        workflowUtils = Mockito.mockStatic(WorkflowUtils.class);
        users = Mockito.mockStatic(Users.class);
        admin = mock(UserI.class);
        users.when(Users::getAdminUser).thenReturn(admin);
    }

    @AfterEach
    void closeMocks() {
        workflowUtils.close();
        users.close();
    }

    private static PersistentWorkflowI workflow(final String status) {
        final PersistentWorkflowI workflow = mock(PersistentWorkflowI.class);
        when(workflow.getWorkflowId()).thenReturn(WORKFLOW_ID);
        when(workflow.getStatus()).thenReturn(status);
        when(workflow.getDetails()).thenReturn("");
        return workflow;
    }

    private void storedStatusIs(final String status) {
        final PersistentWorkflowI stored = workflow(status);
        workflowUtils.when(() -> WorkflowUtils.getUniqueWorkflow(any(UserI.class), eq(String.valueOf(WORKFLOW_ID)))).thenReturn(stored);
    }

    @Test
    void dismissalAfterTheWorkflowWasLoadedIsKept() {
        // Forced race: finalization loaded the workflow as "Failed (Killed)"; the user then dismissed it.
        final PersistentWorkflowI loaded = workflow(KILLED);
        storedStatusIs(ContainerUtils.WORKFLOW_FAILED_DISMISSED);

        ContainerUtils.updateWorkflowStatus(loaded, "Failed", NON_ZERO);

        verify(loaded, never()).setStatus(anyString());
        workflowUtils.verify(() -> WorkflowUtils.save(any(), any()), never());
    }

    @Test
    void dismissedWorkflowIsKept() {
        final PersistentWorkflowI loaded = workflow(ContainerUtils.WORKFLOW_FAILED_DISMISSED);

        ContainerUtils.updateWorkflowStatus(loaded, "Failed", NON_ZERO);

        verify(loaded, never()).setStatus(anyString());
        workflowUtils.verify(() -> WorkflowUtils.save(any(), any()), never());
    }

    @Test
    void dismissedWorkflowIsKeptWhenLookedUpById() {
        storedStatusIs(ContainerUtils.WORKFLOW_FAILED_DISMISSED);

        ContainerUtils.updateWorkflowStatus(String.valueOf(WORKFLOW_ID), "Failed", admin, NON_ZERO);

        workflowUtils.verify(() -> WorkflowUtils.save(any(), any()), never());
    }

    @Test
    void workflowThatWasNotDismissedIsUpdated() {
        final PersistentWorkflowI loaded = workflow(KILLED);
        storedStatusIs(KILLED);

        ContainerUtils.updateWorkflowStatus(loaded, "Failed", NON_ZERO);

        verify(loaded).setStatus("Failed");
        workflowUtils.verify(() -> WorkflowUtils.save(eq(loaded), any()));
    }

    @Test
    void newWorkflowWithoutAnIdIsUpdated() {
        final PersistentWorkflowI fresh = mock(PersistentWorkflowI.class);
        when(fresh.getStatus()).thenReturn("Queued");
        when(fresh.getDetails()).thenReturn("");

        ContainerUtils.updateWorkflowStatus(fresh, "Failed (Queue)", "no server");

        verify(fresh).setStatus("Failed (Queue)");
    }

    @Test
    void recognizesTheDismissedStatus() {
        assertTrue(ContainerUtils.workflowIsDismissed("Failed (Dismissed)"));
        assertTrue(ContainerUtils.workflowIsDismissed("FAILED (DISMISSED) "));
        assertFalse(ContainerUtils.workflowIsDismissed(KILLED));
        assertFalse(ContainerUtils.workflowIsDismissed(null));
    }
}
