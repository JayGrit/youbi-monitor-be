package com.youbi.monitor.service;

import com.youbi.monitor.repository.MonitorRepository;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class NewYouthService {
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");
    private final MonitorRepository repository;

    public NewYouthService(MonitorRepository repository) {
        this.repository = repository;
    }

    public List<Map<String, Object>> chargingVideos(String decision, int page) {
        return repository.query("""
                SELECT p.task_id,p.title,p.bilibili_video_url,p.charging_amount_yuan,
                       c.task_id AS conversion_id,s.status,s.error_message,
                       CASE WHEN p.charging_decision='pending' AND c.task_id IS NULL THEN
                           CASE WHEN a.audit_status IS NULL OR a.audit_status <> 'success' THEN '稿件尚未确认过审'
                                WHEN d.charge_amount_yuan <> 6 THEN '当前文稿动态不是 6 元档'
                                WHEN p.is_charging_video THEN '历史视频的充电状态需要核对'
                                WHEN netdisk.task_id IS NULL THEN '缺少有效的文稿网盘分享' END
                       END AS blocked
                FROM product_podcast p
                JOIN task t ON t.id=p.task_id AND t.task_type='podcast'
                JOIN product_podcast_bilibili_dynamic d ON d.task_id=p.task_id COLLATE utf8mb4_general_ci
                  AND d.topic='newyouth' AND d.is_current=1 AND d.kind='manuscript'
                  AND d.lifecycle_status='published' AND d.visibility_type='charge'
                LEFT JOIN product_podcast_bilibili_audit a ON a.task_id=p.task_id AND BINARY a.bvid=BINARY p.bilibili_video_url
                LEFT JOIN product_podcast_document_netdisk netdisk ON netdisk.task_id=p.task_id COLLATE utf8mb4_general_ci
                  AND netdisk.netdisk_type='baidupan' AND netdisk.status='valid' AND netdisk.expires_at>NOW()
                LEFT JOIN product_podcast_charging_conversion c ON c.podcast_task_id=p.task_id
                LEFT JOIN distributor_task_stages s ON s.task_id=c.task_id
                  AND s.stage_name='publisher' AND s.sub_stage='convert_charging_video'
                WHERE p.charging_decision=? AND NULLIF(p.bilibili_video_url,'') IS NOT NULL
                ORDER BY t.created_at DESC,p.task_id DESC LIMIT 20 OFFSET ?
                """, (rs, ignored) -> {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("taskId", rs.getString("task_id"));
            item.put("title", rs.getString("title"));
            item.put("bvid", rs.getString("bilibili_video_url"));
            item.put("amountYuan", rs.getInt("charging_amount_yuan"));
            item.put("conversionId", rs.getString("conversion_id"));
            item.put("status", rs.getString("status"));
            item.put("error", rs.getString("error_message"));
            item.put("blocked", rs.getString("blocked"));
            return item;
        }, decision, Math.max(0L, (long) page) * 20);
    }

    public List<Map<String, Object>> chargingSubtitles(String taskId) {
        return repository.query("""
                SELECT cue.start_time,cue.end_time,COALESCE(cue.chinese_text,'') AS chinese_text
                FROM whisper_asr_segment cue
                WHERE cue.task_id=? AND EXISTS (
                    SELECT 1 FROM product_podcast_bilibili_dynamic d
                    WHERE d.task_id=cue.task_id COLLATE utf8mb4_general_ci AND d.topic='newyouth' AND d.kind='manuscript')
                ORDER BY cue.item_index
                """, (rs, ignored) -> Map.<String, Object>of(
                "startMs", rs.getLong("start_time"), "endMs", rs.getLong("end_time"),
                "text", rs.getString("chinese_text")), taskId);
    }

    public Map<String, Object> overview(String topic) {
        LocalDateTime now = LocalDateTime.now(SHANGHAI);
        LocalDateTime hour = now.withMinute(0).withSecond(0).withNano(0);
        LocalDateTime midnight = now.toLocalDate().atStartOfDay();
        Account account = repository.query("""
                SELECT id, bilibili_uid, subscribers, bilibili_total_charge_count, bilibili_total_view_count
                FROM uploader_account
                WHERE platform = 'bilibili' AND topic = ? AND is_deprecated = 0
                ORDER BY (bilibili_uid IS NULL OR bilibili_uid = ''), id
                LIMIT 1
                """, (rs, ignored) -> new Account(rs.getLong("id"), rs.getString("bilibili_uid"),
                rs.getObject("subscribers", Long.class), rs.getObject("bilibili_total_charge_count", Long.class),
                rs.getObject("bilibili_total_view_count", Long.class)),
                topic).stream().findFirst().orElse(null);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("generatedAt", now.toString());
        response.put("accountId", account == null ? null : account.id());
        response.put("uid", account == null ? null : account.uid());
        response.put("followerCount", account == null ? null : account.followerCount());
        response.put("viewCount", account == null ? null : account.viewCount());
        response.put("chargeCount", account == null ? null : account.chargeCount());
        if (account == null) {
            response.put("todayRevenue", null);
            response.put("previousHour", emptyPie(hour.minusHours(1), hour));
            response.put("today", emptyPie(midnight, hour));
            response.put("followers", List.of());
            return response;
        }

        long accountId = account.id();
        BigDecimal todayRevenue = repository.query("""
                SELECT estimated_revenue FROM backupper_bilibili_daily_revenue
                WHERE uploader_account_id = ? AND revenue_day = ?
                """, (rs, ignored) -> rs.getBigDecimal("estimated_revenue"), accountId,
                java.sql.Date.valueOf(now.toLocalDate())).stream().findFirst().orElse(null);
        response.put("todayRevenue", todayRevenue);
        Map<LocalDateTime, Run> runs = new HashMap<>();
        repository.query("""
                SELECT id, scheduled_slot FROM product_podcast_web_run
                WHERE uploader_account_id = ? AND finished_at IS NOT NULL
                  AND scheduled_slot BETWEEN ? AND ?
                ORDER BY scheduled_slot
                """, (rs, ignored) -> new Run(rs.getLong("id"), rs.getTimestamp("scheduled_slot").toLocalDateTime()),
                accountId, Timestamp.valueOf(midnight.minusHours(1)), Timestamp.valueOf(hour))
                .forEach(run -> runs.put(run.slot(), run));

        response.put("previousHour", pie(runs.get(hour.minusHours(1)), runs.get(hour),
                hour.minusHours(1), hour, accountId, topic));
        Run baseline = runs.get(midnight);
        Run latest = runs.values().stream()
                .filter(run -> !run.slot().isBefore(midnight))
                .max(Comparator.comparing(Run::slot)).orElse(null);
        response.put("today", pie(baseline, latest, midnight,
                latest == null ? hour : latest.slot(), accountId, topic));
        response.put("followers", followerHours(runs, midnight, hour, accountId));
        return response;
    }

    private Map<String, Object> pie(Run start, Run end, LocalDateTime startSlot,
                                    LocalDateTime endSlot, long accountId, String topic) {
        if (start == null || end == null || !end.slot().isAfter(start.slot())) {
            return emptyPie(startSlot, endSlot);
        }
        List<VideoGrowth> rows = repository.query("""
                SELECT COALESCE(current_data.task_id, bv_podcast.task_id) AS task_id, current_data.bvid,
                       COALESCE(NULLIF(inventory.title, ''), NULLIF(podcast.title, ''),
                                NULLIF(bv_podcast.title, ''), current_data.bvid) AS title,
                       COALESCE(previous_data.view_count, 0) AS previous_views,
                       current_data.view_count AS current_views,
                       COALESCE(podcast.is_charging_video, bv_podcast.is_charging_video, 0) AS is_charging_video,
                       COALESCE(podcast.charging_amount_yuan, bv_podcast.charging_amount_yuan, 0) AS charging_amount_yuan,
                       COALESCE(inventory.published_at, publish_stage.completed_at,
                                uploader.scheduled_publish_at, uploader.completed_at) AS published_at
                FROM (
                    SELECT bvid, MAX(run_id) AS run_id
                    FROM product_podcast_web_video_data_history
                    WHERE uploader_account_id = ? AND run_id <= ? AND view_count IS NOT NULL
                    GROUP BY bvid
                ) current_latest
                JOIN product_podcast_web_video_data_history current_data
                    ON current_data.bvid = current_latest.bvid
                    AND current_data.run_id = current_latest.run_id
                LEFT JOIN (
                    SELECT bvid, MAX(run_id) AS run_id
                    FROM product_podcast_web_video_data_history
                    WHERE uploader_account_id = ? AND run_id <= ? AND view_count IS NOT NULL
                    GROUP BY bvid
                ) previous_latest ON previous_latest.bvid = current_data.bvid
                LEFT JOIN product_podcast_web_video_data_history previous_data
                    ON previous_data.bvid = previous_latest.bvid
                    AND previous_data.run_id = previous_latest.run_id
                LEFT JOIN product_podcast podcast ON podcast.task_id = current_data.task_id
                LEFT JOIN product_podcast bv_podcast
                    ON current_data.task_id IS NULL AND bv_podcast.bilibili_video_url = current_data.bvid
                LEFT JOIN uploader_podcast_stage_job publish_job
                    ON publish_job.task_id = COALESCE(podcast.task_id, bv_podcast.task_id)
                    AND COALESCE(podcast.video_review_approved, bv_podcast.video_review_approved) = 1
                    AND publish_job.sub_stage = 'publish_video_draft' AND publish_job.topic = ?
                    AND CAST(JSON_UNQUOTE(JSON_EXTRACT(publish_job.result_json, '$.bvid')) AS BINARY)
                        = current_data.bvid
                LEFT JOIN distributor_task_stages publish_stage
                    ON publish_stage.task_id = publish_job.task_id AND publish_stage.stage_name = 'uploader'
                    AND publish_stage.sub_stage = publish_job.sub_stage AND publish_stage.status = 'success'
                LEFT JOIN uploader_task uploader
                    ON uploader.task_id = COALESCE(current_data.task_id, bv_podcast.task_id)
                    AND uploader.platform = 'bilibili' AND uploader.topic = ?
                    AND uploader.status = 'success'
                LEFT JOIN product_podcast_web_video_inventory inventory
                    ON inventory.uploader_account_id = ? AND inventory.bvid = current_data.bvid
                WHERE ? <> 'newyouthpod' OR previous_data.view_count IS NOT NULL
                    OR inventory.published_at >= ?
                """, (rs, ignored) -> new VideoGrowth(rs.getString("task_id"), rs.getString("bvid"),
                cleanTitle(rs.getString("title")), rs.getLong("previous_views"), rs.getLong("current_views"),
                rs.getTimestamp("published_at") == null ? null : rs.getTimestamp("published_at").toLocalDateTime(),
                rs.getBoolean("is_charging_video"), rs.getInt("charging_amount_yuan")),
                accountId, end.id(), accountId, start.id(), topic, topic, accountId, topic, Timestamp.valueOf(startSlot));
        return buildPie(startSlot, endSlot, rows);
    }

    static Map<String, Object> buildPie(LocalDateTime start, LocalDateTime end, List<VideoGrowth> rows) {
        List<VideoGrowth> positives = rows.stream().filter(row -> row.growth() > 0)
                .sorted(Comparator.comparingLong(VideoGrowth::growth).reversed()
                        .thenComparing(VideoGrowth::bvid)).toList();
        long total = positives.stream().mapToLong(VideoGrowth::growth).sum();
        List<Map<String, Object>> slices = new ArrayList<>();
        Map<String, Long> groupGrowth = new LinkedHashMap<>();
        groupGrowth.put("today", 0L);
        groupGrowth.put("recent", 0L);
        groupGrowth.put("earlier", 0L);
        positives.forEach(row -> {
            String ageGroup = ageGroup(row.publishedAt(), end.toLocalDate());
            groupGrowth.merge(ageGroup, row.growth(), Long::sum);
            Map<String, Object> slice = new LinkedHashMap<>();
            slice.put("taskId", row.taskId());
            slice.put("bvid", row.bvid());
            slice.put("title", row.title());
            slice.put("url", "https://www.bilibili.com/video/" + row.bvid());
            slice.put("growth", row.growth());
            slice.put("previousViews", row.previousViews());
            slice.put("currentViews", row.currentViews());
            slice.put("publishedAt", row.publishedAt() == null ? null : row.publishedAt().toString());
            slice.put("ageGroup", ageGroup);
            slice.put("isChargingVideo", row.isChargingVideo());
            slice.put("chargingAmountYuan", row.chargingAmountYuan());
            slices.add(slice);
        });
        List<Map<String, Object>> groups = new ArrayList<>();
        groupGrowth.forEach((key, growth) -> groups.add(Map.of("key", key, "growth", growth)));
        Map<String, Object> result = emptyPie(start, end);
        result.put("available", true);
        result.put("totalGrowth", total);
        result.put("groups", groups);
        result.put("comparableVideos", rows.size());
        result.put("negativeCorrections", rows.stream().filter(row -> row.growth() < 0).count());
        result.put("slices", slices);
        return result;
    }

    private static Map<String, Object> emptyPie(LocalDateTime start, LocalDateTime end) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("available", false);
        result.put("startSlot", start.toString());
        result.put("endSlot", end.toString());
        result.put("totalGrowth", 0L);
        result.put("groups", List.of(
                Map.of("key", "today", "growth", 0L),
                Map.of("key", "recent", "growth", 0L),
                Map.of("key", "earlier", "growth", 0L)));
        result.put("comparableVideos", 0);
        result.put("negativeCorrections", 0);
        result.put("slices", List.of());
        return result;
    }

    private List<Map<String, Object>> followerHours(Map<LocalDateTime, Run> runs,
                                                    LocalDateTime midnight, LocalDateTime hour,
                                                    long accountId) {
        Map<Long, Long> counts = new HashMap<>();
        repository.query("""
                SELECT history.run_id, history.follower_count
                FROM product_podcast_web_account_data_history history
                JOIN product_podcast_web_run run ON run.id = history.run_id
                WHERE history.uploader_account_id = ? AND history.follower_count IS NOT NULL
                  AND run.finished_at IS NOT NULL
                  AND run.scheduled_slot BETWEEN ? AND ?
                """, (rs, ignored) -> Map.entry(rs.getLong("run_id"), rs.getLong("follower_count")),
                accountId, Timestamp.valueOf(midnight.minusHours(1)), Timestamp.valueOf(hour))
                .forEach(entry -> counts.put(entry.getKey(), entry.getValue()));
        List<Map<String, Object>> points = new ArrayList<>();
        for (LocalDateTime slot = midnight; !slot.isAfter(hour); slot = slot.plusHours(1)) {
            Run current = runs.get(slot);
            Run previous = runs.get(slot.minusHours(1));
            Long currentCount = current == null ? null : counts.get(current.id());
            Long previousCount = previous == null ? null : counts.get(previous.id());
            Map<String, Object> point = new LinkedHashMap<>();
            point.put("slot", slot.toString());
            point.put("hour", String.format("%02d:00", slot.getHour()));
            point.put("followers", currentCount);
            point.put("previousFollowers", previousCount);
            point.put("growth", currentCount == null || previousCount == null ? null : currentCount - previousCount);
            points.add(point);
        }
        return points;
    }

    private static String cleanTitle(String title) {
        return title == null ? "" : title.replace("\\n", " ").replace('\n', ' ').replace('\r', ' ').trim();
    }

    private static String ageGroup(LocalDateTime publishedAt, LocalDate today) {
        if (publishedAt == null) return "earlier";
        LocalDate date = publishedAt.toLocalDate();
        if (!date.isBefore(today)) return "today";
        return !date.isBefore(today.minusDays(2)) ? "recent" : "earlier";
    }

    private record Account(long id, String uid, Long followerCount, Long chargeCount, Long viewCount) {}

    record Run(long id, LocalDateTime slot) {}

    record VideoGrowth(String taskId, String bvid, String title, long previousViews, long currentViews,
                       LocalDateTime publishedAt, boolean isChargingVideo, int chargingAmountYuan) {
        VideoGrowth(String taskId, String bvid, String title, long previousViews, long currentViews,
                    LocalDateTime publishedAt) {
            this(taskId, bvid, title, previousViews, currentViews, publishedAt, false, 0);
        }

        long growth() { return currentViews - previousViews; }
    }
}
