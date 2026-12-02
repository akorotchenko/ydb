#include "schemeshard_impl.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

namespace NKikimr::NSchemeShard {

void TSchemeShard::RestoreImportItemMetadata(
    TImportInfo& info,
    ui32 itemIdx,
    const TString& metadata)
{
    auto& item = info.Items.at(itemIdx);
    // The stored metadata contains a checksum only if it was admitted at download
    item.Metadata = NBackup::TMetadata::Deserialize(metadata, true);
    if (item.State == TImportInfo::EState::Transferring && item.WaitTxId) {
        NJson::TJsonValue json;
        if (NJson::ReadJsonTree(metadata, &json)) {
            if (const auto& result = json["checksum_validation_result"]; result.IsString()) {
                item.ChecksumValidationResult = result.GetString();
            }
        }
    }
}

void TSchemeShard::PersistImportChecksumResult(
    NIceDb::TNiceDb& db,
    const TImportInfo& info,
    ui32 itemIdx)
{
    const auto& item = info.Items.at(itemIdx);
    NJson::TJsonValue json;
    Y_ENSURE(NJson::ReadJsonTree(item.Metadata.Serialize(), &json) && json.IsMap());
    if (item.ChecksumValidationResult) {
        json["checksum_validation_result"] = *item.ChecksumValidationResult;
    }
    db.Table<Schema::ImportItems>()
        .Key(info.Id, itemIdx)
        .Update(NIceDb::TUpdate<Schema::ImportItems::Metadata>(NJson::WriteJson(&json, false)));
}

} // namespace NKikimr::NSchemeShard
