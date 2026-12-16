package vessel.domain;

import java.util.List;

public record Transition(List<String> nextState, List<GeometryEvent> events) {}
