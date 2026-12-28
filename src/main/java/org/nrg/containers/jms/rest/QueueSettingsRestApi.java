package org.nrg.containers.jms.rest;

import io.swagger.annotations.Api;
import io.swagger.annotations.ApiOperation;
import io.swagger.annotations.ApiParam;
import io.swagger.annotations.ApiResponse;
import io.swagger.annotations.ApiResponses;
import lombok.extern.slf4j.Slf4j;
import org.nrg.action.ClientException;
import org.nrg.action.ServerException;
import org.nrg.containers.jms.preferences.QueuePrefsBean;
import org.nrg.containers.security.ContainerManagerUserAuthorization;
import org.nrg.framework.annotations.XapiRestController;
import org.nrg.prefs.exceptions.InvalidPreferenceName;
import org.nrg.xapi.rest.AbstractXapiRestController;
import org.nrg.xapi.rest.AuthDelegate;
import org.nrg.xapi.rest.XapiRequestMapping;
import org.nrg.xdat.security.services.RoleHolder;
import org.nrg.xdat.security.services.UserManagementServiceI;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.bind.annotation.ResponseStatus;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;

import static org.nrg.xdat.security.helpers.AccessLevel.Authorizer;

@XapiRestController
@RequestMapping(value = "/jms_queues")
@Api("JMS Queue Settings API")
@Slf4j
public class QueueSettingsRestApi extends AbstractXapiRestController {
    private final QueuePrefsBean queuePrefsBean;

    @Autowired
    public QueueSettingsRestApi(QueuePrefsBean queuePrefsBean,
                                final UserManagementServiceI userManagementService,
                                final RoleHolder roleHolder) {
        super(userManagementService, roleHolder);
        this.queuePrefsBean = queuePrefsBean;
    }

    @AuthDelegate(ContainerManagerUserAuthorization.class)
    @ApiOperation(value = "Returns a map of queue settings.", response = Map.class, responseContainer = "Map")
    @ApiResponses({@ApiResponse(code = 200, message = "Queue settings successfully retrieved."),
            @ApiResponse(code = 401, message = "Must be authenticated to access the XNAT REST API."),
            @ApiResponse(code = 500, message = "Unexpected error")})
    @XapiRequestMapping(produces = {MediaType.APPLICATION_JSON_VALUE}, method = RequestMethod.GET, restrictTo = Authorizer)
    @ResponseBody
    public Map<String, Object> getQueueSettings() {
        return queuePrefsBean;
    }

    @AuthDelegate(ContainerManagerUserAuthorization.class)
    @ApiOperation(value = "Sets a map of queue settings.")
    @ApiResponses({@ApiResponse(code = 200, message = "Queue settings successfully set."),
            @ApiResponse(code = 401, message = "Must be authenticated to access the XNAT REST API."),
            @ApiResponse(code = 400, message = "Invalid input."),
            @ApiResponse(code = 500, message = "Unexpected error")})
    @XapiRequestMapping(consumes = {MediaType.APPLICATION_FORM_URLENCODED_VALUE, MediaType.APPLICATION_JSON_VALUE},
            method = RequestMethod.POST, restrictTo = Authorizer)
    @ResponseBody
    public void setQueueSettings(@ApiParam(value = "The map of queue settings properties to be set.", required = true)
                                 @RequestBody final Map<String, String> properties) throws ClientException, ServerException {
        checkRange("staging", properties.get("concurrencyMinStagingQueue"), queuePrefsBean.getConcurrencyMinStagingQueue(),
                properties.get("concurrencyMaxStagingQueue"), queuePrefsBean.getConcurrencyMaxStagingQueue());
        checkRange("finalization", properties.get("concurrencyMinFinalizingQueue"), queuePrefsBean.getConcurrencyMinFinalizingQueue(),
                properties.get("concurrencyMaxFinalizingQueue"), queuePrefsBean.getConcurrencyMaxFinalizingQueue());
        try {
            queuePrefsBean.setBatch(properties);
        } catch (InvalidPreferenceName e) {
            // Log frames only: exception messages and nested causes can contain preference values.
            final String key = String.valueOf(e.getPreference()).replaceAll("\\p{Cntrl}", "_");
            final String frames = Arrays.stream(e.getStackTrace())
                    .map(StackTraceElement::toString)
                    .collect(Collectors.joining("\n\tat ", "\n\tat ", ""));
            log.warn("JMS queue save rejected by {} for preference {}{}", e.getClass().getName(), key, frames);
            throw new ClientException(e.getMessage());
        } catch (Exception e) {
            throw new ServerException(e.getMessage());
        }
    }

    @ResponseStatus(value = HttpStatus.BAD_REQUEST)
    @ExceptionHandler(value = {ClientException.class})
    public String handleInvalidSettings(final ClientException e) {
        return e.getMessage();
    }

    /**
     * Checks the limits a queue would have after saving. A limit missing from the request keeps its current value.
     */
    private static void checkRange(final String queue, final String newMin, final Integer currentMin,
                                   final String newMax, final Integer currentMax) throws ClientException {
        if (newMin == null && newMax == null) {
            return;
        }
        final int min = newMin == null ? currentMin : parseLimit(queue, "min", newMin);
        final int max = newMax == null ? currentMax : parseLimit(queue, "max", newMax);
        if (min > max) {
            throw new ClientException("The " + queue + " queue min concurrency (" + min + ") must not be greater than its max concurrency (" + max + ").");
        }
    }

    private static int parseLimit(final String queue, final String limit, final String value) throws ClientException {
        try {
            final int parsed = Integer.parseInt(value.trim());
            if (parsed > 0) {
                return parsed;
            }
        } catch (NumberFormatException ignored) {
            // Reported below.
        }
        throw new ClientException("The " + queue + " queue " + limit + " concurrency must be a whole number from 1 to " + Integer.MAX_VALUE + ".");
    }
}
