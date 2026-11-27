# 基于官方 Elasticsearch 8.13.4 预装中文 IK 分词器（匹配 doc/es/book.http 中的 ik_smart）
FROM elasticsearch:8.13.4

# 安装与 ES 版本完全一致的 analysis-ik 插件
RUN elasticsearch-plugin install --batch \
    https://get.infini.cloud/elasticsearch/analysis-ik/8.13.4
