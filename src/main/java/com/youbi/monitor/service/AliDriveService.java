package com.youbi.monitor.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.youbi.monitor.dto.AliDriveDownloadRequest;
import com.youbi.monitor.dto.AliDrivePreflightResult;
import com.youbi.monitor.dto.AliDriveTransferResult;
import com.youbi.monitor.dto.AliDriveUploadRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

@Service
public class AliDriveService {
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private final ObjectMapper objectMapper;
    private final String backupperBase;
    private final String netdiskToken;
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30))
            .build();

    public AliDriveService(
            ObjectMapper objectMapper,
            @Value("${NETDISK_BACKUPPER_BASE:http://127.0.0.1:8219}") String backupperBase,
            @Value("${NETDISK_INTERNAL_TOKEN:}") String netdiskToken
    ) {
        this.objectMapper = objectMapper;
        this.backupperBase = backupperBase.strip().replaceAll("/+$", "");
        this.netdiskToken = netdiskToken;
    }

    public Map<String, Object> me() throws IOException, InterruptedException {
        return objectMapper.convertValue(backupper("me", null), MAP_TYPE);
    }

    public Map<String, Object> list(String path) throws IOException, InterruptedException {
        String value = path == null || path.isBlank() ? "/" : path.strip();
        String query = URLEncoder.encode(value, StandardCharsets.UTF_8);
        return objectMapper.convertValue(backupper("compat/list?path=" + query, null), MAP_TYPE);
    }

    public AliDriveTransferResult upload(AliDriveUploadRequest request) throws IOException, InterruptedException {
        return objectMapper.treeToValue(backupper("compat/upload", request), AliDriveTransferResult.class);
    }

    public AliDriveTransferResult download(AliDriveDownloadRequest request) throws IOException, InterruptedException {
        return objectMapper.treeToValue(backupper("compat/download", request), AliDriveTransferResult.class);
    }

    public AliDrivePreflightResult preflight(AliDriveDownloadRequest request) throws IOException, InterruptedException {
        return objectMapper.treeToValue(backupper("compat/preflight", request), AliDrivePreflightResult.class);
    }

    private JsonNode backupper(String endpoint, Object payload) throws IOException, InterruptedException {
        if (backupperBase.isBlank() || netdiskToken.isBlank()) {
            throw new IOException("Backupper netdisk URL or token is missing");
        }
        Duration timeout = endpoint.endsWith("download") || endpoint.endsWith("upload")
                ? Duration.ofMinutes(30) : Duration.ofMinutes(3);
        HttpRequest.Builder request = HttpRequest.newBuilder(
                        URI.create(backupperBase + "/api/netdisk/alidrive/" + endpoint))
                .timeout(timeout)
                .header("Authorization", "Bearer " + netdiskToken);
        if (payload != null) {
            request.header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(payload)));
        }
        HttpResponse<String> response = httpClient.send(request.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IOException("Backupper AliDrive request failed with HTTP " + response.statusCode());
        }
        return objectMapper.readTree(response.body());
    }
}
