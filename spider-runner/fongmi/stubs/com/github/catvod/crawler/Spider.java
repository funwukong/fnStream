package com.github.catvod.crawler;

import android.content.Context;

import java.util.HashMap;
import java.util.List;

/** Compile-only stub of the host spider API signatures.
 *  Not packaged into the jar; the host app provides the real class. */
public abstract class Spider {
    public void init(Context context, String extend) throws Exception {}
    public String homeContent(boolean filter) throws Exception { return ""; }
    public String homeVideoContent() throws Exception { return ""; }
    public String categoryContent(String tid, String pg, boolean filter,
                                  HashMap<String, String> extend) throws Exception { return ""; }
    public String detailContent(List<String> ids) throws Exception { return ""; }
    public String searchContent(String key, boolean quick) throws Exception { return ""; }
    public String searchContent(String key, boolean quick, String pg) throws Exception { return ""; }
    public String playerContent(String flag, String id,
                                List<String> vipFlags) throws Exception { return ""; }
}
