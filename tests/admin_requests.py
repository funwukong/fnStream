"""管理写请求使用当前测试配置，普通影视请求不携带管理头。"""


def post_admin(client, path, **kwargs):
    import app

    assert path.startswith("/v/api/ext/")
    return client.post(path, headers={"x-fnmedia-admin-token": app.config.read("admin_token")},
                       **kwargs)

def get_admin(client, path, **kwargs):
    import app

    assert path.startswith("/v/api/ext/")
    return client.get(path, headers={"x-fnmedia-admin-token": app.config.read("admin_token")},
                      **kwargs)
