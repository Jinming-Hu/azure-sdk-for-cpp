// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#include "token_credential_session_cache.hpp"

#include <azure/core/io/body_stream.hpp>
#include <azure/storage/blobs/blob_options.hpp>
#include <azure/storage/common/internal/constants.hpp>
#include <azure/storage/common/internal/shared_key_policy.hpp>
#include <azure/storage/common/internal/storage_bearer_token_auth.hpp>
#include <azure/storage/common/internal/storage_url.hpp>

#include <stdexcept>

namespace Azure { namespace Storage { namespace Blobs { namespace _detail {

  namespace {
    const Azure::Core::Context::Key SessionContextKey;
  }

  class SessionSigningPolicy final : public Azure::Core::Http::Policies::HttpPolicy {
  public:
    explicit SessionSigningPolicy(std::string accountName) : m_accountName(std::move(accountName))
    {
    }

    std::unique_ptr<HttpPolicy> Clone() const override
    {
      return std::make_unique<SessionSigningPolicy>(*this);
    }

    std::unique_ptr<Azure::Core::Http::RawResponse> Send(
        Azure::Core::Http::Request& request,
        Azure::Core::Http::Policies::NextHttpPolicy nextPolicy,
        Azure::Core::Context const& context) const override
    {
      SessionTokenInfo session;
      if (context.TryGetValue(SessionContextKey, session))
      {
        request.RemoveHeader(Azure::Storage::_internal::HttpHeaderAuthorization);
        request.SetHeader(
            Azure::Storage::_internal::HttpHeaderAuthorization,
            "Session " + session.Token + ":"
                + Azure::Storage::_internal::SharedKeyPolicy::GetSignature(
                    request, m_accountName, session.Key));
      }
      return nextPolicy.Send(request, context);
    }

  private:
    std::string m_accountName;
  };

  class SessionAuthenticationPolicy final
      : public Azure::Storage::_internal::StorageBearerTokenAuthenticationPolicy {
  public:
    SessionAuthenticationPolicy(
        std::shared_ptr<const Azure::Core::Credentials::TokenCredential> credential,
        Azure::Core::Credentials::TokenRequestContext tokenRequestContext,
        bool enableTenantDiscovery,
        std::shared_ptr<Blobs::SessionCache> cache)
        : StorageBearerTokenAuthenticationPolicy(
              std::move(credential),
              std::move(tokenRequestContext),
              enableTenantDiscovery),
          m_cache(cache->m_cache)
    {
    }

    std::unique_ptr<HttpPolicy> Clone() const override
    {
      return std::make_unique<SessionAuthenticationPolicy>(*this);
    }

  private:
    std::shared_ptr<TokenCredentialSessionCache> m_cache;

    bool IsRequestEligible(Azure::Core::Http::Request& request, const Azure::Core::Url& requestUrl)
        const
    {
      using Azure::Core::Http::HttpMethod;

      // Sessions are scoped to the endpoint the cache was created for (Blob or DFS); requests to
      // any other host, such as a secondary endpoint, are ineligible.
      const auto& serviceUrl = m_cache->GetServiceUrl();
      if (requestUrl.GetHost() != serviceUrl.GetHost())
      {
        return false;
      }

      // Find the container and blob segments, accounting for path-style service URLs. A request
      // must target a blob, not the service or container itself.
      const auto& path = requestUrl.GetPath();
      const auto& servicePath = serviceUrl.GetPath();
      size_t start = 0;
      if (!servicePath.empty() && path.compare(0, servicePath.size(), servicePath) == 0)
      {
        start = servicePath.size();
      }
      while (start < path.size() && path[start] == '/')
      {
        ++start;
      }
      const auto containerEnd = path.find('/', start);
      if (containerEnd == std::string::npos || containerEnd == start
          || containerEnd + 1 == path.size())
      {
        return false;
      }

      // Container-scoped operations are not eligible for a blob session.
      const auto query = requestUrl.GetQueryParameters();
      if (query.count("restype") != 0)
      {
        return false;
      }

      const auto component = query.find("comp");
      const auto& method = request.GetMethod();
      if (method == HttpMethod::Get || method == HttpMethod::Head)
      {
        // Plain GET (Get Blob, DFS Path Read) and HEAD (Get Blob Properties, DFS Get Properties
        // including `action=getAccessControl`/`getStatus`) requests address the path itself.
        return component == query.end();
      }

      // Only block-blob writes are eligible. Require a body to exclude copy-from-URL operations,
      // which use the same PUT routes but have no request body.
      if (method != HttpMethod::Put || request.GetBodyStream() == nullptr
          || request.GetHeader("x-ms-copy-source").HasValue())
      {
        return false;
      }
      if (component != query.end())
      {
        // Put Block and Put Block List are distinguished by their `comp` query parameter.
        return component->second == "block" || component->second == "blocklist";
      }
      // A PUT without `comp` is Put Blob only when it explicitly creates a block blob.
      const auto blobType = request.GetHeader("x-ms-blob-type");
      return blobType.HasValue() && blobType.Value() == "BlockBlob";
    }

    std::unique_ptr<Azure::Core::Http::RawResponse> AuthorizeAndSendRequest(
        Azure::Core::Http::Request& request,
        Azure::Core::Http::Policies::NextHttpPolicy& nextPolicy,
        Azure::Core::Context const& context) const override
    {
      SessionContext sessionRequestContext{request.GetUrl()};
      const auto hostHeader = request.GetHeader("Host");
      if (hostHeader.HasValue())
      {
        sessionRequestContext.Url.SetHost(
            Azure::Core::Url(request.GetUrl().GetScheme() + "://" + hostHeader.Value()).GetHost());
      }

      if (!IsRequestEligible(request, sessionRequestContext.Url))
      {
        return StorageBearerTokenAuthenticationPolicy::AuthorizeAndSendRequest(
            request, nextPolicy, context);
      }

      auto session = m_cache->GetSession(sessionRequestContext, context);
      if (!session.HasValue())
      {
        return StorageBearerTokenAuthenticationPolicy::AuthorizeAndSendRequest(
            request, nextPolicy, context);
      }

      auto sessionContext = context.WithValue(SessionContextKey, SessionTokenInfo(session.Value()));
      auto response = nextPolicy.Send(request, sessionContext);
      if (response->GetStatusCode() != Azure::Core::Http::HttpStatusCode::Unauthorized)
      {
        return response;
      }

      m_cache->InvalidateSession(sessionRequestContext, session.Value());
      // The bearer fallback runs within the same retry-policy attempt.
      if (auto bodyStream = request.GetBodyStream())
      {
        bodyStream->Rewind();
      }
      request.RemoveHeader(Azure::Storage::_internal::HttpHeaderAuthorization);
      return StorageBearerTokenAuthenticationPolicy::AuthorizeAndSendRequest(
          request, nextPolicy, context);
    }
  };

  TokenAuthenticationPolicies CreateTokenAuthenticationPolicies(
      const std::string& clientUrl,
      std::shared_ptr<const Azure::Core::Credentials::TokenCredential> credential,
      Azure::Core::Credentials::TokenRequestContext tokenRequestContext,
      bool enableTenantDiscovery,
      const BlobClientOptions& options)
  {
    const auto createBearerPolicy = [&credential,
                                     &tokenRequestContext,
                                     enableTenantDiscovery]() -> TokenAuthenticationPolicies {
      TokenAuthenticationPolicies policies;
      policies.TokenAuthPolicy
          = std::make_unique<Azure::Storage::_internal::StorageBearerTokenAuthenticationPolicy>(
              std::move(credential), std::move(tokenRequestContext), enableTenantDiscovery);
      return policies;
    };

    if (options.Session.Mode != SessionMode::Enabled)
    {
      return createBearerPolicy();
    }

    auto cache = options.Session.Cache;
    auto accountName = options.Session.AccountName;
    if (!cache || accountName.empty())
    {
      auto urlParts = Azure::Storage::_internal::ParseStorageUrl(Azure::Core::Url(clientUrl));
      if (!urlParts.HasValue())
      {
        throw std::invalid_argument(
            "SessionOptions.AccountName and the Blob service URL could not be determined from the "
            "client URL. Specify both SessionOptions.AccountName and SessionOptions.Cache for "
            "custom endpoints.");
      }
      if (!accountName.empty() && accountName != urlParts.Value().AccountName)
      {
        throw std::invalid_argument(
            "SessionOptions.AccountName does not match the account name in the client URL.");
      }
      accountName = std::move(urlParts.Value().AccountName);
      if (!cache)
      {
        cache = std::make_shared<Blobs::TokenCredentialSessionCache>(
            urlParts.Value().ServiceUrl, credential, options);
      }
    }
    TokenAuthenticationPolicies policies;
    policies.TokenAuthPolicy = std::make_unique<SessionAuthenticationPolicy>(
        std::move(credential),
        std::move(tokenRequestContext),
        enableTenantDiscovery,
        std::move(cache));
    policies.FinalAuthPolicy = std::make_unique<SessionSigningPolicy>(std::move(accountName));
    return policies;
  }

}}}} // namespace Azure::Storage::Blobs::_detail
