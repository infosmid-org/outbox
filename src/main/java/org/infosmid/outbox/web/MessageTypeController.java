package org.infosmid.outbox.web;

import org.infosmid.outbox.MessageTypeService;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The message registry, for a Message Type Owner (UC-005 Manage Message Types).
 */
@RestController
@RequestMapping("/outbox/message-types")
public class MessageTypeController {

    private final MessageTypeService service;

    public MessageTypeController(MessageTypeService service) {
        this.service = service;
    }

    /**
     * UC-005 steps 1 to 6, A1, A2, A3: registers the message type, or updates it for its owner.
     */
    @PutMapping("/{name}")
    public MessageTypeResponse register(@PathVariable String name, @RequestBody RegisterMessageTypeRequest request) {
        return MessageTypeResponse.from(service.register(request.toCommand(name)));
    }

    /**
     * UC-005 A4, A6, A7: the owner deactivates one of its message types.
     */
    @PostMapping("/{name}/deactivate")
    public MessageTypeResponse deactivate(@PathVariable String name, @RequestBody OwnerRequest request) {
        return MessageTypeResponse.from(service.deactivate(name, request.owner()));
    }

    /**
     * UC-005 A5, A6, A7: the owner reactivates one of its deactivated message types.
     */
    @PostMapping("/{name}/reactivate")
    public MessageTypeResponse reactivate(@PathVariable String name, @RequestBody OwnerRequest request) {
        return MessageTypeResponse.from(service.reactivate(name, request.owner()));
    }
}
