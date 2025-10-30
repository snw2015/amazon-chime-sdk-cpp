// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#include "utils/logging.h"

#include "controllers/meeting_controller.h"
#include "controllers/meeting_controller_configuration.h"
#include "controllers/meeting_controller_dependencies.h"
#include "controllers/keypress_controller.h"
#include "observers/audio_events_observer.h"
#include "observers/lifecycle_observer.h"
#include "observers/presence_events_observer.h"
#include "observers/session_description_observer.h"
#include "observers/video_events_observer.h"
#include "observers/data_message_observer.h"
#include "observers/peer_connection_observer.h"

#include "signaling/signaling_client.h"
#include "signaling/signaling_client_configuration.h"
#include "signaling/default_signaling_client_factory.h"

#define CXXOPTS_NO_RTTI

#include "cxxopts.hpp"

#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>

using namespace chime;

struct MeetingCliOptions {
  std::string attendee_id;
  std::string external_user_id;
  std::string join_token;
  std::string audio_host_url;
  std::string signaling_url;
  std::string meeting_id;
  std::string external_meeting_id;
};

class CredentialObserver : public WebsocketObserver {
 public:
  CredentialObserver() : future_(promise_.get_future()) {}

  void OnWebsocketBinaryReceived(const std::vector<uint8_t>& data) override {
    Resolve(std::string(data.begin(), data.end()));
  }

  void OnWebsocketError(WebsocketErrorStatus error) override {
    Reject("Websocket error: " + error.description);
  }

  void OnWebsocketClosed(WebsocketStatus status) override {
    Reject("Websocket closed: " + status.description);
  }

  std::future<std::string> TakeFuture() { return std::move(future_); }

 private:
  void Resolve(const std::string& payload) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (completed_) return;
    completed_ = true;
    promise_.set_value(payload);
  }

  void Reject(const std::string& error_message) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (completed_) return;
    completed_ = true;
    promise_.set_exception(std::make_exception_ptr(std::runtime_error(error_message)));
  }

  std::promise<std::string> promise_;
  std::future<std::string> future_;
  std::mutex mutex_;
  bool completed_ = false;
};

std::optional<std::string> ExtractJsonString(const std::string& json, const std::string& key) {
  const std::string key_pattern = "\"" + key + "\"";
  const auto key_position = json.find(key_pattern);
  if (key_position == std::string::npos) {
    return std::nullopt;
  }

  const auto colon_position = json.find(':', key_position + key_pattern.size());
  if (colon_position == std::string::npos) {
    return std::nullopt;
  }

  auto first_quote = json.find('"', colon_position);
  if (first_quote == std::string::npos) {
    return std::nullopt;
  }

  auto second_quote = json.find('"', first_quote + 1);
  while (second_quote != std::string::npos && json[second_quote - 1] == '\\') {
    second_quote = json.find('"', second_quote + 1);
  }

  if (second_quote == std::string::npos) {
    return std::nullopt;
  }

  return json.substr(first_quote + 1, second_quote - first_quote - 1);
}

bool UpdateOptionsFromPayload(const std::string& payload, MeetingCliOptions& options) {
  struct FieldMapping {
    const char* key;
    std::string MeetingCliOptions::*member;
  };

  const FieldMapping mappings[] = {
      {"attendee_id", &MeetingCliOptions::attendee_id},
      {"external_user_id", &MeetingCliOptions::external_user_id},
      {"join_token", &MeetingCliOptions::join_token},
      {"audio_host_url", &MeetingCliOptions::audio_host_url},
      {"signaling_url", &MeetingCliOptions::signaling_url},
      {"meeting_id", &MeetingCliOptions::meeting_id},
      {"external_meeting_id", &MeetingCliOptions::external_meeting_id},
  };

  for (const auto& mapping : mappings) {
    auto value = ExtractJsonString(payload, mapping.key);
    if (!value) {
      std::cout << "Missing field '" << mapping.key << "' in websocket payload." << std::endl;
      return false;
    }
    options.*(mapping.member) = *value;
  }

  return true;
}

std::optional<std::string> FetchCredentialsFromWebsocket(const std::string& url, LogLevel log_level) {
  CredentialObserver observer;
  WebsocketConfiguration configuration;
  configuration.url = url;
  configuration.level = log_level;

  DefaultWebsocketFactory websocket_factory;
  auto websocket = websocket_factory.CreateWebsocket(configuration, &observer);
  if (!websocket) {
    std::cout << "Unable to create websocket for credential retrieval." << std::endl;
    return std::nullopt;
  }

  auto future = observer.TakeFuture();

  websocket->Connect();
  bool run_started = false;
  if (future.wait_for(std::chrono::seconds(0)) != std::future_status::ready && websocket->IsPollable()) {
    websocket->Run();
    run_started = true;
  }

  auto status = future.wait_for(std::chrono::seconds(10));
  if (run_started) {
    websocket->StopRun();
  }
  websocket->Close();

  if (status != std::future_status::ready) {
    std::cout << "Timed out waiting for credentials from websocket." << std::endl;
    return std::nullopt;
  }

  try {
    return future.get();
  } catch (const std::exception& error) {
    std::cout << "Failed to retrieve credentials from websocket: " << error.what() << std::endl;
    return std::nullopt;
  }
}

std::optional<MeetingSessionConfiguration> createMeetingConfiguration(const MeetingCliOptions& options) {
  if (options.attendee_id.empty() || options.external_user_id.empty() || options.join_token.empty() ||
      options.audio_host_url.empty() || options.signaling_url.empty() || options.meeting_id.empty() ||
      options.external_meeting_id.empty()) {
    return std::nullopt;
  }

  MeetingSessionCredentials credentials{options.attendee_id, options.external_user_id, options.join_token};
  MeetingSessionURLs urls{options.audio_host_url, options.signaling_url};
  MeetingSessionConfiguration configuration{options.meeting_id, options.external_meeting_id, std::move(credentials),
                                             std::move(urls)};

  return configuration;
}

int main(int argc, char* argv[]) {
  cxxopts::Options options("my_cli", "Running Cli demo application");
  options.allow_unrecognised_options();
  try {
    options.add_options()("l,log_level", "Log level [verbose, debug, info, warning, error, off]",
                          cxxopts::value<std::string>()->default_value("info"))(
        "m,meeting_id", "Meeting ID [JoinInfo.Meeting.MeetingId]", cxxopts::value<std::string>()->default_value(""))(
        "e,external_meeting_id", "External meeting ID [JoinInfo.Meeting.ExternalMeetingId]",
        cxxopts::value<std::string>()->default_value(""))(
        "h,audio_host_url", "Audio host URL [JoinInfo.Meeting.MediaPlacement.AudioHostUrl]",
        cxxopts::value<std::string>()->default_value(""))(
        "s,signaling_url", "Signaling URL [JoinInfo.Meeting.MediaPlacement.SignalingUrl]",
        cxxopts::value<std::string>()->default_value(""))("a,attendee_id",
                                                          "Attendee ID [JoinInfo.Attendee.Attendee.AttendeeId]",
                                                          cxxopts::value<std::string>()->default_value(""))(
        "u,external_user_id", "External attendee ID [JoinInfo.Attendee.Attendee.ExternalUserId]",
        cxxopts::value<std::string>()->default_value(""))("j,join_token",
                                                          "Join token [JoinInfo.Attendee.Attendee.JoinToken]",
                                                          cxxopts::value<std::string>()->default_value(""))(
        "c,credential_ws_url", "Websocket URL that provides meeting credentials as JSON",
        cxxopts::value<std::string>()->default_value(""));
  } catch (const std::exception& e) {
    std::cout << e.what() << std::endl;
    return 0;
  }

  auto result = options.parse(argc, argv);
  webrtc::PeerConnectionFactoryDependencies peer_connection_factory_dependencies;

  std::string log_level_string = result["log_level"].as<std::string>();
  MeetingCliOptions meeting_options{result["attendee_id"].as<std::string>(),
                                    result["external_user_id"].as<std::string>(),
                                    result["join_token"].as<std::string>(),
                                    result["audio_host_url"].as<std::string>(),
                                    result["signaling_url"].as<std::string>(),
                                    result["meeting_id"].as<std::string>(),
                                    result["external_meeting_id"].as<std::string>()};

  const std::string credential_ws_url = result["credential_ws_url"].as<std::string>();
  if (!credential_ws_url.empty()) {
    std::cout << "Fetching meeting credentials from websocket: " << credential_ws_url << std::endl;
    const auto payload = FetchCredentialsFromWebsocket(credential_ws_url, StringToLogLevel(log_level_string));
    if (!payload) {
      std::cout << "Unable to retrieve credentials from websocket." << std::endl;
      return 0;
    }

    if (!UpdateOptionsFromPayload(*payload, meeting_options)) {
      std::cout << "Received invalid credentials from websocket." << std::endl;
      return 0;
    }
  }

  std::string attendee_name = meeting_options.external_user_id;
  const auto separator_position = attendee_name.find('#');
  if (separator_position != std::string::npos) {
    attendee_name = attendee_name.substr(separator_position + 1);
  }

  std::cout << "\nAttendee Name: " << attendee_name << std::endl;
  std::cout << "Attendee ID: " << meeting_options.attendee_id << std::endl;
  std::cout << "Meeting Name: " << meeting_options.external_meeting_id << std::endl;
  std::cout << "Meeting ID: " << meeting_options.meeting_id << std::endl;
  std::cout << "Current Log Level: " << log_level_string << std::endl;

  std::optional<MeetingSessionConfiguration> meeting_configuration = createMeetingConfiguration(meeting_options);
  if (!meeting_configuration) {
      std::cout << "Could not create meeting configuration. You may be missing a value" << std::endl;
      return 0;
  }

  SignalingClientConfiguration signaling_configuration;
  signaling_configuration.meeting_configuration = *meeting_configuration;

  DefaultSignalingDependencies signaling_dependencies {};
  auto client =
      DefaultSignalingClientFactory::CreateSignalingClient(signaling_configuration, std::move(signaling_dependencies));

  MeetingControllerConfiguration configuration;
  configuration.meeting_configuration = *meeting_configuration;
  configuration.log_level = log_level_string;
  auto session_description_observer = std::make_unique<SessionDescriptionObserver>();
  std::shared_ptr<MeetingController> controller
      = MeetingController::Create(configuration, std::move(client), session_description_observer.get());

  session_description_observer->controller_ = controller.get();
  auto peer_connection_observer = std::make_unique<PeerConnectionObserver>(controller.get());
  auto audio_events_observer = std::make_unique<AudioEventsObserver>();
  controller->signaling_client_->AddSignalingClientObserver(audio_events_observer.get());
  auto data_message_observer = std::make_unique<DataMessageObserver>();
  controller->signaling_client_->AddSignalingClientObserver(data_message_observer.get());
  auto video_events_observer = std::make_unique<VideoEventsObserver>(controller.get(),
                                                                     session_description_observer.get());
  controller->signaling_client_->AddSignalingClientObserver(video_events_observer.get());
  auto lifecycle_observer = std::make_unique<LifecycleObserver>(controller.get(),
                                                                peer_connection_observer.get(),
                                                                video_events_observer.get(),
                                                                session_description_observer.get());
  controller->signaling_client_->AddSignalingClientObserver(lifecycle_observer.get());
  auto presence_events_observer = std::make_unique<PresenceEventsObserver>();
  controller->signaling_client_->AddSignalingClientObserver(presence_events_observer.get());

  controller->Start();

  auto keypressController = std::make_unique<KeypressController>(controller);
  return keypressController->Exec();
}
