package org.infosmid.outbox.web;

import org.infosmid.outbox.BusinessRuleException;
import org.infosmid.outbox.InvalidMessageTypeException;
import org.infosmid.outbox.InvalidSubscriptionException;
import org.infosmid.outbox.UnknownSubscriberException;
import org.infosmid.outbox.MessageTypeNotOwnedException;
import org.infosmid.outbox.MessageTypePrefixTakenException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

import java.net.URI;

/**
 * Maps the rejections of the outbox API to RFC 9457 Problem Details. It applies only to the outbox controllers, so
 * the error handling of the application stays as it is.
 */
@RestControllerAdvice(assignableTypes = {MessageTypeController.class, SubscriberController.class})
public class OutboxApiExceptionHandler extends ResponseEntityExceptionHandler {

    /** UC-005 A1: the definition is invalid; the problem names every rule broken. */
    @ExceptionHandler(InvalidMessageTypeException.class)
    ProblemDetail invalid(InvalidMessageTypeException e) {
        ProblemDetail problem = problem(HttpStatus.BAD_REQUEST, "Invalid message type", e);
        problem.setProperty("errors", e.getBrokenRules());
        return problem;
    }

    /** UC-005 A2: the problem names the overlapping prefix, not the message types of its owner. */
    @ExceptionHandler(MessageTypePrefixTakenException.class)
    ProblemDetail prefixTaken(MessageTypePrefixTakenException e) {
        ProblemDetail problem = problem(HttpStatus.CONFLICT, "Business rule violated", e);
        problem.setProperty("prefix", e.getPrefix());
        return problem;
    }

    /** UC-005 A6: the message type is not registered for this owner. */
    @ExceptionHandler(MessageTypeNotOwnedException.class)
    ProblemDetail notOwned(MessageTypeNotOwnedException e) {
        return problem(HttpStatus.NOT_FOUND, "Not found", e);
    }

    /** UC-004 step 2, A1, A2: the subscription criteria are not valid. */
    @ExceptionHandler(InvalidSubscriptionException.class)
    ProblemDetail invalidSubscription(InvalidSubscriptionException e) {
        ProblemDetail problem = problem(HttpStatus.BAD_REQUEST, "Invalid subscription", e);
        problem.setProperty("errors", e.getProblems());
        return problem;
    }

    /** UC-002 A1: no subscription exists under the subscriber name. */
    @ExceptionHandler(UnknownSubscriberException.class)
    ProblemDetail unknownSubscriber(UnknownSubscriberException e) {
        return problem(HttpStatus.NOT_FOUND, "Not found", e);
    }

    /** UC-004 A4 and every other violated business rule. */
    @ExceptionHandler(BusinessRuleException.class)
    ProblemDetail ruleViolated(BusinessRuleException e) {
        return problem(HttpStatus.CONFLICT, "Business rule violated", e);
    }

    private static ProblemDetail problem(HttpStatus status, String title, RuntimeException e) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, e.getMessage());
        problem.setTitle(title);
        problem.setType(URI.create("urn:problem:" + e.getClass().getSimpleName()));
        return problem;
    }
}
