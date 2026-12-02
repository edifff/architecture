package ru.archlabs.chat.coordination;

/**
 * One candidacy in a key election.
 */
record ElectionVote(String serviceId, int load) {
    ElectionVote {
        if (serviceId == null || serviceId.isBlank()) {
            throw new IllegalArgumentException("Service id must not be blank");
        }
        if (load < 0) {
            throw new IllegalArgumentException("Load must not be negative");
        }
    }
}
