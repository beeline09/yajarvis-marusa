//! Сборка gRPC-клиента облака ВК из proto/ (схемы извлечены из стокового voice-agent;
//! service.proto восстановлен по шаблонным именам в бинарнике — см. marusa-proto/).
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/vk/voice/grpc/front/v1/service/service.proto",
        "proto/vk/voice/grpc/front/v1/api/phrase/speech.proto",
        "proto/vk/voice/grpc/front/v1/api/phrase/result.proto",
        "proto/vk/voice/grpc/front/v1/api/client_probe/auth_ready.proto",
        "proto/vk/voice/grpc/front/v1/model/client/capabilities.proto",
        "proto/vk/voice/grpc/front/v1/model/client/client_data.proto",
        "proto/vk/voice/grpc/front/v1/model/client/device.proto",
        "proto/vk/voice/grpc/front/v1/model/client/geo.proto",
        "proto/vk/voice/grpc/front/v1/model/client/media_state.proto",
        "proto/vk/voice/grpc/front/v1/model/client/player_data.proto",
        "proto/vk/voice/grpc/front/v1/model/client/state.proto",
        "proto/vk/voice/grpc/front/v1/model/options/request.proto",
        "proto/vk/voice/grpc/front/v1/model/phrase_commands/commands.proto",
    ];
    tonic_build::configure()
        .build_client(true)
        .build_server(false)
        .compile_protos(&protos, &["proto"])?;
    Ok(())
}
