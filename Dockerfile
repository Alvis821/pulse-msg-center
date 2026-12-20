# ======================== Stage 1: Maven 构建阶段 ========================
FROM maven:3.9.9-eclipse-temurin-21-alpine AS builder

WORKDIR /build

# 写入阿里云 Maven 镜像配置，加速国内环境依赖拉取
RUN mkdir -p /root/.m2 && cat <<'EOF' > /root/.m2/settings.xml
<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"
          xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
          xsi:schemaLocation="http://maven.apache.org/SETTINGS/1.0.0 https://maven.apache.org/xsd/settings-1.0.0.xsd">
  <mirrors>
    <mirror>
      <id>aliyunmaven</id>
      <mirrorOf>*</mirrorOf>
      <name>Aliyun Central Mirror</name>
      <url>https://maven.aliyun.com/repository/public</url>
    </mirror>
  </mirrors>
</settings>
EOF

# 先拷贝 pom.xml 预热依赖缓存层，源码改动时不重复下载依赖
COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B -q -DskipTests package

# ======================== Stage 2: 精简 JRE 运行阶段 ========================
FROM eclipse-temurin:21-jre-alpine

WORKDIR /app

# 创建非 root 运行用户，降低容器安全风险
RUN addgroup -S pulse && adduser -S pulse -G pulse

COPY --from=builder /build/target/pulse-msg-center-*.jar /app/app.jar
RUN chown -R pulse:pulse /app

USER pulse

ENV TZ=Asia/Shanghai
ENV JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100 -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/tmp/heapdump.hprof -Duser.timezone=Asia/Shanghai"

EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=25s --retries=3 \
  CMD wget -q --spider http://127.0.0.1:8080/actuator/health || exit 1

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
