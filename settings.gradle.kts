rootProject.name = "coroutines-kafka-consumer"

include(":ckc-core")
include(":ckc-warmup")
include(":ckc-spring-boot-starter")
include(":ckc-benchmarks")
include(":ckc-demo-contracts")
include(":ckc-demo")
include(":ckc-demo-load-test")
include(":ckc-demo-stubs")

project(":ckc-benchmarks").projectDir = file("benchmarks/ckc-benchmarks")
project(":ckc-demo-contracts").projectDir = file("demo/ckc-demo-contracts")
project(":ckc-demo").projectDir = file("demo/ckc-demo")
project(":ckc-demo-load-test").projectDir = file("demo/ckc-demo-load-test")
project(":ckc-demo-stubs").projectDir = file("demo/ckc-demo-stubs")
