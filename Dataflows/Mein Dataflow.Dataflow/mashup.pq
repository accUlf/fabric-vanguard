[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Query_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "Customer ID", DestinationColumnName = "Customer ID"], [SourceColumnName = "Name", DestinationColumnName = "Name"], [SourceColumnName = "First Name", DestinationColumnName = "First Name"], [SourceColumnName = "Sex", DestinationColumnName = "Sex"], [SourceColumnName = "City", DestinationColumnName = "City"], [SourceColumnName = "Adress", DestinationColumnName = "Adress"], [SourceColumnName = "Birthday", DestinationColumnName = "Birthday"]}], DynamicSchema = true, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared Query = let
  Source = SharePoint.Files("https://accantec.sharepoint.com/sites/TSCFabric", [ApiVersion = 15]),
  Navigation = Source{[Name = "Kunden.csv", #"Folder Path" = "https://accantec.sharepoint.com/sites/TSCFabric/Freigegebene Dokumente/TSC/Demodaten/"]}[Content],
  #"Imported CSV" = Csv.Document(Navigation, [Delimiter = ";", Columns = 8, QuoteStyle = QuoteStyle.None]),
  #"Promoted headers" = Table.PromoteHeaders(#"Imported CSV", [PromoteAllScalars = true]),
  #"Changed column type" = Table.TransformColumnTypes(#"Promoted headers", {{"", Int64.Type}, {"Customer ID", Int64.Type}, {"Name", type text}, {"First Name", type text}, {"Sex", type text}, {"City", type text}, {"Adress", type text}, {"Birthday", type datetime}})
in
  #"Changed column type";
shared Query_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "6984ae31-fc6c-4b2b-a0b9-7aed081e3e86"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "8bc3b07a-7138-4602-95c4-f78f0ef32f99"]}[Data],
  TableNavigation = Navigation_2{[Id = "TestTable", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
