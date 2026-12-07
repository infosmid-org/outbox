package org.infosmid.outbox.web;

import jakarta.servlet.http.HttpServletResponse;
import org.infosmid.outbox.DeliveryService;
import org.infosmid.outbox.HandedOverMessage;
import org.infosmid.outbox.ReplyTimeoutException;
import org.infosmid.outbox.SubscriptionService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.concurrent.TimeoutException;

/**
 * The messages of a direct Subscriber (UC-004 Manage Subscriptions, UC-002 Receive Messages).
 */
@RestController
@RequestMapping("/outbox/subscribers/{subscriberName}")
public class SubscriberController {

    private static final JsonMapper JSON = JsonMapper.builder().findAndAddModules().build();

    private final SubscriptionService subscriptions;
    private final DeliveryService deliveries;

    public SubscriberController(SubscriptionService subscriptions, DeliveryService deliveries) {
        this.subscriptions = subscriptions;
        this.deliveries = deliveries;
    }

    /**
     * UC-004 steps 1 to 7, A1 to A10: subscribes and waits for the messages. The reply is written and flushed inside
     * the unit of work of the hand-over (UC-004 BR-011).
     */
    @PostMapping("/messages")
    public void subscribe(@PathVariable String subscriberName, @RequestBody SubscribeRequest request,
            HttpServletResponse response) {
        subscriptions.subscribe(request.toCommand(subscriberName), reply -> write(reply, response));
    }

    /**
     * UC-002 steps 1 to 5, A1 to A7: reports the outcome of messages handed to the Subscriber.
     */
    @PostMapping("/outcomes")
    public List<OutcomeResponse> report(@PathVariable String subscriberName,
            @RequestBody List<OutcomeRequest> outcomes) {
        return deliveries.report(subscriberName, outcomes.stream()
                .map(OutcomeRequest::toOutcome).toList()).stream().map(OutcomeResponse::from).toList();
    }

    private static void write(List<HandedOverMessage> reply, HttpServletResponse response) throws IOException {
        byte[] body = JSON.writeValueAsBytes(reply.stream().map(MessageResponse::from).toList());
        try {
            response.setStatus(HttpServletResponse.SC_OK);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.setContentLength(body.length);
            OutputStream out = response.getOutputStream();
            out.write(body);
            out.flush();
            response.flushBuffer();
        } catch (IOException e) {
            if (timedOut(e)) {
                throw new ReplyTimeoutException(e);
            }
            throw e;
        }
    }

    private static boolean timedOut(Throwable error) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof SocketTimeoutException || cause instanceof TimeoutException) {
                return true;
            }
        }
        return false;
    }
}
