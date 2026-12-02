package ru.archlabs.chat.api;

/**
 * Facade that exposes the stored entity-to-service assignment.
 */
public final class ShardFacade {
    private final ChatGateway gateway;

    ShardFacade(ChatGateway gateway) {
        this.gateway = gateway;
    }

    public ShardAssignment find(String user) {
        return gateway.shardAssignment(FacadeSupport.requireUser(user));
    }
}
