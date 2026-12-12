package com.youbi.monitor.controller;

import com.youbi.monitor.service.NewYouthService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.List;

@RestController
public class NewYouthController {
    private final NewYouthService service;

    public NewYouthController(NewYouthService service) {
        this.service = service;
    }

    @GetMapping("/api/newyouth/overview")
    public Map<String, Object> overview(@RequestParam(defaultValue = "newyouth") String topic) {
        return service.overview(topic);
    }

    @GetMapping("/api/newyouth/charging-videos")
    public List<Map<String, Object>> chargingVideos(@RequestParam(defaultValue = "pending") String decision,
                                                     @RequestParam(defaultValue = "0") int page) {
        return service.chargingVideos(decision, page);
    }

    @GetMapping("/api/newyouth/charging-videos/{taskId}/subtitles")
    public List<Map<String, Object>> chargingSubtitles(@PathVariable String taskId) {
        return service.chargingSubtitles(taskId);
    }
}
