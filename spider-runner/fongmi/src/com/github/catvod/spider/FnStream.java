package com.github.catvod.spider;

import android.content.Context;

import com.github.catvod.crawler.Spider;

import org.json.JSONArray;
import org.json.JSONObject;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;

/**
 * 飞牛 fnStream 蜘蛛（自研）：把飞牛虚拟库映射为 FongMi 站点分类。
 * ext = {"base":"http://NAS:5666","token":"设备令牌"}。
 * 六接口走 fnStream 设备 API（配对令牌绑定账号，权限/成人隔离
 * 由服务端判定）。只对接公开接口签名，不含 FongMi 本体代码。
 */
public class FnStream extends Spider {

    private String base = "";
    private String token = "";

    @Override
    public void init(Context context, String extend) throws Exception {
        JSONObject ext = new JSONObject(extend == null ? "{}" : extend);
        base = ext.optString("base", "").replaceAll("/+$", "");
        token = ext.optString("token", "");
    }

    // ---------- HTTP ----------
    private JSONObject call(String path, String method, JSONObject body)
            throws Exception {
        HttpURLConnection conn = (HttpURLConnection) new URL(
                base + "/v/api/ext/device/api/v1" + path).openConnection();
        conn.setConnectTimeout(10000);
        conn.setReadTimeout(45000);
        conn.setRequestMethod(method);
        conn.setRequestProperty("x-fnstream-device-token", token);
        conn.setRequestProperty("Accept", "application/json");
        if (body != null) {
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json");
            try (OutputStream os = conn.getOutputStream()) {
                os.write(body.toString().getBytes(StandardCharsets.UTF_8));
            }
        }
        InputStream in = conn.getResponseCode() >= 400
                ? conn.getErrorStream() : conn.getInputStream();
        StringBuilder sb = new StringBuilder();
        if (in != null) {
            try (BufferedReader r = new BufferedReader(
                    new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) sb.append(line);
            }
        }
        return new JSONObject(sb.length() == 0 ? "{}" : sb.toString());
    }

    private static JSONArray dataArray(JSONObject root) {
        Object data = root.opt("data");
        if (data instanceof JSONArray) return (JSONArray) data;
        if (data instanceof JSONObject) {
            JSONArray list = ((JSONObject) data).optJSONArray("list");
            return list == null ? new JSONArray() : list;
        }
        return new JSONArray();
    }

    private String resolve(String url) {
        if (url == null || url.isEmpty()) return "";
        if (url.startsWith("http://") || url.startsWith("https://")) return url;
        if (url.startsWith("/online/"))
            return base + "/v/api/ext/device" + url;
        if (url.startsWith("/v/api/v1/"))
            return base + "/v/api/ext/device/api/v1"
                    + url.substring("/v/api/v1".length());
        if (url.startsWith("/v/media/"))
            return base + "/v/api/ext/device/media"
                    + url.substring("/v/media".length());
        return base + (url.startsWith("/") ? url : "/" + url);
    }

    private String poster(JSONObject o) {
        String[] keys = {"poster", "posters", "vod_pic", "pic", "cover",
                "image", "thumb", "backdrop", "backdrops"};
        for (String k : keys) {
            Object v = o.opt(k);
            if (v instanceof String && !((String) v).isEmpty())
                return resolve((String) v);
            if (v instanceof JSONArray && ((JSONArray) v).length() > 0) {
                Object first = ((JSONArray) v).opt(0);
                if (first instanceof String)
                    return resolve((String) first);
                if (first instanceof JSONObject) {
                    String u = ((JSONObject) first).optString("url", "");
                    if (!u.isEmpty()) return resolve(u);
                }
            }
        }
        return "";
    }

    private JSONObject vod(JSONObject o) throws Exception {
        String guid = o.optString("guid", "");
        String title = o.optString("title", o.optString("name", ""));
        String year = o.optString("release_date", "");
        if (year.length() < 4) year = o.optString("year", "");
        if (year.length() > 4) year = year.substring(0, 4);
        JSONObject v = new JSONObject();
        v.put("vod_id", guid);
        v.put("vod_name", title);
        v.put("vod_pic", poster(o));
        v.put("vod_remarks", o.optString("remarks",
                o.optString("ancestor_name", "")));
        v.put("vod_year", year);
        v.put("vod_content", o.optString("overview", ""));
        return v;
    }

    private JSONArray vods(JSONArray arr) throws Exception {
        JSONArray out = new JSONArray();
        for (int i = 0; i < arr.length(); i++) {
            JSONObject o = arr.optJSONObject(i);
            if (o == null || o.optString("guid", "").isEmpty()) continue;
            out.put(vod(o));
        }
        return out;
    }

    // ---------- 六接口 ----------
    @Override
    public String homeContent(boolean filter) throws Exception {
        JSONArray libs = dataArray(call("/mediadb/list", "GET", null));
        JSONArray classes = new JSONArray();
        for (int i = 0; i < libs.length(); i++) {
            JSONObject o = libs.optJSONObject(i);
            if (o == null) continue;
            String guid = o.optString("guid", "");
            String title = o.optString("title", o.optString("name", ""));
            if (guid.isEmpty() || title.isEmpty()) continue;
            classes.put(new JSONObject()
                    .put("type_id", guid).put("type_name", title));
        }
        return new JSONObject().put("class", classes).toString();
    }

    @Override
    public String homeVideoContent() throws Exception {
        JSONObject root = call("/play/list", "GET", null);
        return new JSONObject().put("list", vods(dataArray(root))).toString();
    }

    @Override
    public String categoryContent(String tid, String pg, boolean filter,
                                  HashMap<String, String> extend)
            throws Exception {
        int page = 1;
        try { page = Math.max(1, Integer.parseInt(pg)); }
        catch (NumberFormatException ignored) { }
        JSONObject body = new JSONObject()
                .put("ancestor_guid", tid)
                .put("page", page).put("page_size", 60);
        JSONObject root = call("/item/list", "POST", body);
        JSONArray list = vods(dataArray(root));
        int total = root.optJSONObject("data") == null ? list.length()
                : root.optJSONObject("data").optInt("total", list.length());
        int pageCount = Math.max(page, (total + 59) / 60);
        return new JSONObject()
                .put("page", page).put("pagecount", pageCount)
                .put("limit", 60).put("total", total)
                .put("list", list).toString();
    }

    private JSONArray children(String parentGuid) throws Exception {
        JSONObject body = new JSONObject()
                .put("parent_guid", parentGuid)
                .put("ancestor_guid", parentGuid)
                .put("page", 1).put("page_size", 200);
        return dataArray(call("/item/list", "POST", body));
    }

    @Override
    public String detailContent(List<String> ids) throws Exception {
        JSONArray out = new JSONArray();
        for (String id : ids) {
            JSONObject detail = call("/item/" + URLEncoder.encode(id, "UTF-8")
                    .replace("+", "%20"), "GET", null);
            JSONObject data = detail.optJSONObject("data");
            JSONObject v = data == null
                    ? new JSONObject().put("vod_id", id) : vod(data);
            StringBuilder eps = new StringBuilder();
            JSONArray kids = children(id);
            for (int i = 0; i < kids.length(); i++) {
                JSONObject k = kids.optJSONObject(i);
                if (k == null) continue;
                String kg = k.optString("guid", "");
                if (kg.isEmpty()) continue;
                // 季节点再展开集
                JSONArray sub = children(kg);
                if (sub.length() > 0
                        && sub.optJSONObject(0) != null
                        && sub.optJSONObject(0).optInt("episode_number", 0) > 0) {
                    for (int j = 0; j < sub.length(); j++) {
                        JSONObject e = sub.optJSONObject(j);
                        if (e == null) continue;
                        appendEp(eps, e);
                    }
                } else {
                    appendEp(eps, k);
                }
            }
            if (eps.length() == 0) eps.append("正片$").append(id);
            v.put("vod_play_from", "飞牛");
            v.put("vod_play_url", eps.toString());
            out.put(v);
        }
        return new JSONObject().put("list", out).toString();
    }

    private void appendEp(StringBuilder eps, JSONObject e) {
        String g = e.optString("guid", "");
        if (g.isEmpty()) return;
        String name = e.optString("title", e.optString("name", ""));
        if (name.isEmpty()) {
            int n = e.optInt("episode_number", 0);
            name = n > 0 ? "第" + n + "集" : "正片";
        }
        if (eps.length() > 0) eps.append("#");
        eps.append(name.replace("#", " ").replace("$", " "))
                .append("$").append(g);
    }

    @Override
    public String searchContent(String key, boolean quick) throws Exception {
        String q = URLEncoder.encode(key, "UTF-8");
        JSONObject root = call("/search/list?q=" + q, "GET", null);
        return new JSONObject().put("list", vods(dataArray(root))).toString();
    }

    @Override
    public String searchContent(String key, boolean quick, String pg)
            throws Exception {
        return searchContent(key, quick);
    }

    @Override
    public String playerContent(String flag, String id,
                                List<String> vipFlags) throws Exception {
        JSONObject info = call("/play/info", "POST",
                new JSONObject().put("item_guid", id));
        JSONObject data = info.optJSONObject("data");
        String mediaGuid = data == null ? "" : data.optString("media_guid", "");
        String videoGuid = data == null ? "" : data.optString("video_guid", "");
        String url = "";
        if (!mediaGuid.isEmpty()) {
            try {
                JSONObject play = call("/play/play", "POST", new JSONObject()
                        .put("media_guid", mediaGuid)
                        .put("video_guid", videoGuid));
                JSONObject pd = play.optJSONObject("data");
                if (pd != null) url = resolve(pd.optString("play_link", ""));
            } catch (Exception ignored) { }
            if (url.isEmpty()) {
                url = base + "/v/api/ext/device/api/v1/media/range/"
                        + URLEncoder.encode(mediaGuid, "UTF-8")
                        .replace("+", "%20");
            }
        }
        JSONObject header = new JSONObject()
                .put("x-fnstream-device-token", token);
        return new JSONObject()
                .put("parse", 0).put("playUrl", "")
                .put("url", url).put("header", header).toString();
    }
}
