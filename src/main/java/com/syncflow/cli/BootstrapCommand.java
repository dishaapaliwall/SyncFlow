package com.syncflow.cli;

import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Command(
        name = "bootstrap",
        description = "Copy existing source data to target first, then start CDC",
        mixinStandardHelpOptions = true
)
public class BootstrapCommand implements Runnable {

    @Option(
            names = {"-t", "--tables"},
            description = "Comma-separated list of tables to bootstrap (e.g. -t departments,employees)",
            split = ","
    )
    private List<String> tables;

    public BootstrapCommand() {
    }

    @Override
    public void run() {
        System.out.println("Sending BOOTSTRAP request to SyncFlow (Snapshot existing data + CDC)...");

        String jsonBody = "{}";
        if (tables != null && !tables.isEmpty()) {
            Map<String, String> map = new LinkedHashMap<>();
            for (String t : tables) {
                if (t != null && !t.isBlank()) {
                    String[] parts = t.trim().split("=");
                    if (parts.length == 2) {
                        map.put(parts[0].trim(), parts[1].trim());
                    } else {
                        map.put(parts[0].trim(), parts[0].trim());
                    }
                }
            }
            if (!map.isEmpty()) {
                jsonBody = "{" + map.entrySet().stream()
                        .map(e -> "\"" + e.getKey() + "\":\"" + e.getValue() + "\"")
                        .collect(Collectors.joining(",")) + "}";
            }
            System.out.println("Custom tables specified: " + map.keySet());
        }

        String response = ApiClient.post("/bootstrap", jsonBody);
        System.out.println("Response: " + response);
    }
}